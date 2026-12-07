package com.catnmice.launcher;

import android.content.Context;
import android.content.SharedPreferences;
import android.os.SystemClock;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.HttpsURLConnection;

/** A short-lived opt-in lease in the same Magic Servers directory as the desktop gateway. */
final class ManagedDirectory implements AutoCloseable {
    private static final String DB = "projects/magic-servers-1ca0c/databases/(default)/documents";
    private static final String STORE = "https://firestore.googleapis.com/v1/" + DB;
    private static final String COLLECTION = "/managedGameDirectories/lanternrelay/lobbies/";
    // Public Firebase client config shared by the PC directory; writes require an authenticated owner.
    private static final String KEY = "AIzaSyC_Pf_pwVsBKhX0hxJimSqOj_HYCM-fi0w";
    private final SharedPreferences identity;
    private final GameServer host;
    private final String origin;
    interface Listener { void status(String code, String message); }
    private final Listener listener;
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();
    private final SecureRandom random = new SecureRandom();
    private volatile boolean closed;
    private String code = "", updateTime = "", uid = "", token = "";
    private long refreshAt;

    ManagedDirectory(Context context, GameServer host, String origin, Listener listener) {
        this.identity = context.getSharedPreferences("catnmice-managed-identity", Context.MODE_PRIVATE);
        this.host = host;
        this.origin = origin;
        this.listener = listener;
    }

    static boolean supports(String origin) {
        return origin.matches("https://[a-z0-9]+(?:-[a-z0-9]+)*\\.trycloudflare\\.com")
                && origin.substring(8, origin.indexOf('.')).length() <= 63;
    }

    void start() {
        worker.scheduleWithFixedDelay(this::refresh, 0, 25, TimeUnit.SECONDS);
    }

    private void refresh() {
        if (closed) return;
        try {
            HostService.verifyProbe(new URL(origin + host.getJoinPath() + "probe"), host.getInstanceToken());
            authenticate();
            if (closed) return;
            for (int attempt = 0; attempt < 8 && !closed; attempt++) {
                if (code.isEmpty()) code = String.format(Locale.US, "%04d", random.nextInt(10000));
                if (updateTime.isEmpty()) {
                    // Only take an expired document, and guard that read with its exact update time.
                    try {
                        JSONObject previous = request(STORE + COLLECTION + code, "GET", null, token, false);
                        String expiration = previous.getJSONObject("fields").getJSONObject("expiresAt")
                                .getString("timestampValue");
                        if (Instant.parse(expiration).isAfter(Instant.now())) {
                            code = "";
                            continue;
                        }
                        updateTime = previous.getString("updateTime");
                    } catch (ResponseException error) {
                        if (error.status != 404) throw error;
                    }
                }
                int players = host.getPlayerCount(), capacity = host.getCapacity();
                JSONObject fields = obj("ownerUid", obj("stringValue", uid),
                        "hostId", obj("stringValue", host.getHostId()),
                        "name", obj("stringValue", "Lantern Relay · Android"),
                        "visibility", obj("stringValue", "public"), "origin", obj("stringValue", origin),
                        "joinUrl", obj("stringValue", origin + "/__catnmice/join"),
                        "phase", obj("stringValue", "playing"), "players", obj("integerValue", String.valueOf(players)),
                        "capacity", obj("integerValue", String.valueOf(capacity)), "queued", obj("integerValue", "0"),
                        "joinable", obj("booleanValue", players < capacity),
                        "expiresAt", obj("timestampValue", Instant.now().plusSeconds(90).toString()));
                JSONObject write = obj("update", obj("name", DB + COLLECTION + code, "fields", fields),
                        "updateTransforms", new JSONArray().put(obj("fieldPath", "updatedAt", "setToServerValue", "REQUEST_TIME")),
                        "currentDocument", updateTime.isEmpty() ? obj("exists", false) : obj("updateTime", updateTime));
                try {
                    if (closed) return;
                    updateTime = commit(write).getJSONArray("writeResults").getJSONObject(0).getString("updateTime");
                    if (!closed) listener.status(code, "Listed in CatnMice Live Lobbies.");
                    return;
                } catch (ResponseException error) {
                    if (error.status == 409 || error.status == 412 || "FAILED_PRECONDITION".equals(error.code)
                            || "ALREADY_EXISTS".equals(error.code)) {
                        updateTime = ""; code = ""; continue;
                    }
                    throw error;
                }
            }
            throw new IOException("No directory code available");
        } catch (Exception error) {
            if (error instanceof ResponseException && ((ResponseException) error).status == 401) refreshAt = 0;
            if (!closed) listener.status("", "Live Lobbies could not refresh this listing. The direct invitation still works.");
        }
    }

    private void authenticate() throws IOException, JSONException {
        if (SystemClock.elapsedRealtime() < refreshAt) return;
        String refresh = identity.getString("refresh", "");
        if (!refresh.isEmpty()) {
            try {
                JSONObject next = request("https://securetoken.googleapis.com/v1/token?key=" + KEY, "POST",
                        "grant_type=refresh_token&refresh_token=" + URLEncoder.encode(refresh, "UTF-8"), "", true);
                setIdentity(next.getString("user_id"), next.getString("id_token"),
                        next.getString("refresh_token"), next.getLong("expires_in"));
                return;
            } catch (ResponseException error) {
                if (error.status != 400 && error.status != 401) throw error;
            }
        }
        JSONObject created = request("https://identitytoolkit.googleapis.com/v1/accounts:signUp?key=" + KEY,
                "POST", obj("returnSecureToken", true).toString(), "", false);
        setIdentity(created.getString("localId"), created.getString("idToken"),
                created.getString("refreshToken"), created.getLong("expiresIn"));
    }

    private void setIdentity(String uid, String token, String refresh, long seconds) {
        this.uid = uid;
        this.token = token;
        refreshAt = SystemClock.elapsedRealtime() + Math.max(1, seconds - 60) * 1000;
        identity.edit().putString("refresh", refresh).apply();
    }

    private JSONObject commit(JSONObject write) throws IOException, JSONException {
        return request(STORE + ":commit", "POST", obj("writes", new JSONArray().put(write)).toString(), token, false);
    }

    @Override public void close() {
        if (closed) return;
        closed = true;
        worker.execute(() -> {
            if (!code.isEmpty() && !updateTime.isEmpty()) {
                try {
                    authenticate();
                    commit(obj("delete", DB + COLLECTION + code, "currentDocument", obj("updateTime", updateTime)));
                } catch (Exception ignored) { /* Offline leases automatically expire after 90 seconds. */ }
            }
        });
        worker.shutdown();
    }

    private static JSONObject obj(Object... pairs) throws JSONException {
        JSONObject value = new JSONObject();
        for (int i = 0; i < pairs.length; i += 2) value.put((String)pairs[i], pairs[i + 1]);
        return value;
    }

    private static final class ResponseException extends IOException {
        final int status;
        final String code;
        ResponseException(int status, String code) {
            super("Directory returned " + status);
            this.status = status;
            this.code = code;
        }
    }

    private static JSONObject request(String url, String method, String body, String token, boolean form)
            throws IOException, JSONException {
        HttpsURLConnection connection = (HttpsURLConnection)new URL(url).openConnection();
        try {
            connection.setRequestMethod(method);
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(5000);
            connection.setInstanceFollowRedirects(false);
            connection.setUseCaches(false);
            if (!token.isEmpty()) connection.setRequestProperty("Authorization", "Bearer " + token);
            if (body != null) {
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", form ? "application/x-www-form-urlencoded" : "application/json");
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                connection.setFixedLengthStreamingMode(bytes.length);
                try (OutputStream stream = connection.getOutputStream()) { stream.write(bytes); }
            }
            int status = connection.getResponseCode();
            InputStream response = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
            String raw = "";
            if (response != null) {
                try (InputStream in = response; ByteArrayOutputStream out = new ByteArrayOutputStream()) {
                    byte[] buffer = new byte[4096];
                    for (int n; (n = in.read(buffer)) != -1;) {
                        if (out.size() + n > 131072) throw new IOException("Directory response too large.");
                        out.write(buffer, 0, n);
                    }
                    raw = out.toString("UTF-8");
                }
            }
            if (status < 200 || status >= 300) {
                String code = "";
                try {
                    JSONObject error = new JSONObject(raw).optJSONObject("error");
                    if (error != null) code = error.optString("status");
                } catch (JSONException ignored) { }
                throw new ResponseException(status, code);
            }
            return new JSONObject(raw);
        } finally {
            connection.disconnect();
        }
    }
}
