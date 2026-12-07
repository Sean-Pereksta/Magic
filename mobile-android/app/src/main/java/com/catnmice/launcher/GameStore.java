package com.catnmice.launcher;

import android.content.Context;
import android.content.res.AssetManager;
import android.net.Uri;
import android.webkit.MimeTypeMap;
import android.webkit.WebResourceResponse;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

/** Installs verified immutable game releases and swaps the active pointer after extraction. */
public final class GameStore {
    private static final String FEED = "https://raw.githubusercontent.com/Sean-Pereksta/Magic/codex/catnmice-android-v1-package/mobile-android/distribution/catalog.json";
    private static final String SUFFIX = ".games.catnmice.invalid";
    private static final String RELEASE_PATH = "/_release/";
    private static final Object INSTALL_LOCK = new Object();
    private static final long ARCHIVE_LIMIT = 128L << 20;
    private static final long EXTRACT_LIMIT = 512L << 20;
    private static final int INDEX_LIMIT = 1 << 20;

    public static final class Game {
        public final String id, title, description, entry, sha256, url;
        public final int version;
        public final long bytes;
        public final boolean host;

        private Game(JSONObject item) throws JSONException, IOException {
            id = item.getString("id");
            title = item.getString("title");
            description = item.optString("description", "");
            entry = item.getString("entry");
            sha256 = item.getString("sha256").toLowerCase(Locale.ROOT);
            version = item.getInt("version");
            bytes = item.optLong("bytes", 0L);
            url = item.getString("url");
            host = item.optBoolean("host", false);
            if (!validId(id) || title.trim().isEmpty() || version < 1 ||
                    !validPath(entry) || !sha256.matches("[0-9a-f]{64}")) {
                throw new IOException("Invalid game metadata for " + id);
            }
            requireHttps(new URL(url));
        }

        private JSONObject json() throws JSONException {
            return new JSONObject().put("id", id).put("title", title).put("description", description)
                    .put("entry", entry).put("sha256", sha256).put("version", version)
                    .put("url", url).put("host", host).put("bytes", bytes);
        }

        private String release() { return version + "-" + sha256; }
    }

    private final AssetManager assets;
    private final File root;
    private final File gamesRoot;

    public GameStore(Context context) {
        assets = context.getApplicationContext().getAssets();
        root = new File(context.getFilesDir(), "mobile-library");
        gamesRoot = new File(root, "games");
    }

    private static boolean validId(String id) {
        return id != null && id.matches("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?");
    }

    private static boolean validPath(String path) {
        if (path == null || path.isEmpty() || path.length() > 2048 || path.indexOf('\\') >= 0 ||
                path.indexOf(':') >= 0 || path.indexOf('\0') >= 0) return false;
        for (String segment : path.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) return false;
        }
        return true;
    }

    private static void requireHttps(URL url) throws IOException {
        if (!"https".equalsIgnoreCase(url.getProtocol()) || url.getHost().isEmpty() ||
                url.getUserInfo() != null) throw new IOException("Game downloads require HTTPS");
    }

    private static byte[] readSmall(InputStream input) throws IOException {
        try (InputStream in = input; ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            transfer(in, out, INDEX_LIMIT);
            return out.toByteArray();
        }
    }

    interface InstallProgress {
        void update(long copied, boolean unpacking);
    }

    private static long transfer(InputStream in, OutputStream out, long limit) throws IOException {
        return transfer(in, out, limit, null);
    }

    private static long transfer(InputStream in, OutputStream out, long limit, InstallProgress progress) throws IOException {
        byte[] buffer = new byte[32768];
        long count = 0;
        long nextUpdate = 1L << 20;
        int n;
        while ((n = in.read(buffer)) != -1) {
            count += n;
            if (count > limit) throw new IOException("Download or extracted files exceed the size limit");
            out.write(buffer, 0, n);
            if (progress != null && count >= nextUpdate) {
                progress.update(count, false);
                nextUpdate = count + (1L << 20);
            }
        }
        return count;
    }

    private static LinkedHashMap<String, Game> parseCatalog(byte[] raw) throws IOException {
        try {
            JSONArray entries = new JSONObject(new String(raw, StandardCharsets.UTF_8)).getJSONArray("games");
            LinkedHashMap<String, Game> games = new LinkedHashMap<>();
            if (entries.length() > 1000) throw new IOException("Catalog has too many games");
            for (int i = 0; i < entries.length(); i++) {
                Game game = new Game(entries.getJSONObject(i));
                if (games.put(game.id, game) != null) throw new IOException("Duplicate game " + game.id);
            }
            return games;
        } catch (JSONException e) { throw new IOException("Invalid game catalog", e); }
    }

    private LinkedHashMap<String, Game> bundled() throws IOException {
        return parseCatalog(readSmall(assets.open("catalog.json")));
    }

    private static void merge(Map<String, Game> map, Game game) {
        Game current = map.get(game.id);
        if (current == null || current.version < game.version) map.put(game.id, game);
    }

    public List<Game> games() throws IOException {
        Map<String, Game> result = bundled();
        File cache = new File(root, "catalog.json");
        if (cache.isFile()) {
            try {
                for (Game game : parseCatalog(readSmall(new FileInputStream(cache))).values()) merge(result, game);
            } catch (IOException ignored) { /* A damaged cache can be refreshed and never hides bundled games. */ }
        }
        File[] dirs = gamesRoot.listFiles();
        if (dirs != null) for (File dir : dirs) {
            if (!validId(dir.getName())) continue;
            Game active = active(dir.getName());
            if (active != null) merge(result, active);
        }
        return new ArrayList<>(result.values());
    }

    private static InputStream download(String address) throws IOException {
        URL url = new URL(address);
        for (int redirects = 0; redirects <= 5; redirects++) {
            requireHttps(url);
            HttpURLConnection connection = (HttpURLConnection)url.openConnection();
            try {
                connection.setInstanceFollowRedirects(false);
                connection.setConnectTimeout(12000);
                connection.setReadTimeout(30000);
                connection.setRequestProperty("User-Agent", "CatnMice-Mobile");
                connection.setUseCaches(false);
                int code = connection.getResponseCode();
                if (code == 301 || code == 302 || code == 303 || code == 307 || code == 308) {
                    String next = connection.getHeaderField("Location");
                    if (next == null) throw new IOException("Missing download redirect");
                    url = new URL(url, next);
                    connection.disconnect();
                    continue;
                }
                if (code != 200) throw new IOException("Download returned HTTP " + code);
                return new FilterInputStream(connection.getInputStream()) {
                    @Override public void close() throws IOException {
                        try { super.close(); } finally { connection.disconnect(); }
                    }
                };
            } catch (IOException e) { connection.disconnect(); throw e; }
        }
        throw new IOException("Too many redirects");
    }

    public List<Game> refresh() throws IOException {
        byte[] index = readSmall(download(FEED));
        parseCatalog(index);
        atomicWrite(new File(root, "catalog.json"), index);
        return games();
    }

    private static void atomicWrite(File destination, byte[] data) throws IOException {
        Files.createDirectories(destination.getParentFile().toPath());
        Path temp = Files.createTempFile(destination.getParentFile().toPath(), ".write-", ".tmp");
        try {
            try (FileOutputStream out = new FileOutputStream(temp.toFile())) {
                out.write(data);
                out.getFD().sync();
            }
            Files.move(temp, destination.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temp); }
    }

    private Game active(String id) {
        if (!validId(id)) return null;
        File dir = new File(gamesRoot, id);
        try {
            byte[] raw = readSmall(new FileInputStream(new File(dir, "active.json")));
            Game game = new Game(new JSONObject(new String(raw, StandardCharsets.UTF_8)));
            File entry = new File(new File(dir, "releases/" + game.release()), game.entry);
            return id.equals(game.id) && entry.isFile() ? game : null;
        } catch (IOException | JSONException ignored) { return null; }
    }

    public int installedVersion(String id) {
        Game game = active(id);
        return game == null ? 0 : game.version;
    }

    public File installedDir(String id) throws IOException {
        Game game = active(id);
        if (game == null) throw new IOException("Install the game first");
        return new File(new File(gamesRoot, id), "releases/" + game.release());
    }

    public Uri playUri(String id) throws IOException {
        Game game = active(id);
        if (game == null) throw new IOException("Install the game first");
        return new Uri.Builder().scheme("https").authority(id + SUFFIX)
                .path(RELEASE_PATH + game.release() + "/" + game.entry).build();
    }

    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
    }

    private static String hex(byte[] digest) {
        StringBuilder result = new StringBuilder(digest.length * 2);
        for (byte b : digest) result.append(String.format(Locale.ROOT, "%02x", b & 255));
        return result.toString();
    }

    private static void unpack(File archive, File target) throws IOException {
        long remaining = EXTRACT_LIMIT;
        try (ZipFile zip = new ZipFile(archive)) {
            if (zip.size() == 0 || zip.size() > 12000) throw new IOException("Unexpected game archive size");
            Enumeration<? extends ZipEntry> entries = zip.entries();
            while (entries.hasMoreElements()) {
                ZipEntry entry = entries.nextElement();
                String path = entry.getName();
                if (entry.isDirectory()) path = path.substring(0, path.length() - 1);
                if (!validPath(path)) throw new IOException("Invalid game archive path");
                Path destination = new File(target, path).toPath();
                if (entry.isDirectory()) { Files.createDirectories(destination); continue; }
                Files.createDirectories(destination.getParent());
                try (InputStream in = zip.getInputStream(entry);
                     OutputStream out = Files.newOutputStream(destination, StandardOpenOption.CREATE_NEW)) {
                    remaining -= transfer(in, out, remaining);
                }
            }
        }
    }

    private static void discard(File file) {
        File[] children = file.listFiles();
        if (children != null) for (File child : children) discard(child);
        file.delete();
    }

    private InputStream openPack(Game game) throws IOException {
        Game local = bundled().get(game.id);
        if (local != null && local.sha256.equals(game.sha256)) {
            try { return assets.open("packs/" + game.id + ".zip"); }
            catch (FileNotFoundException unbundled) { /* The catalog may list download-only titles. */ }
        }
        return download(game.url);
    }

    public void install(Game game) throws IOException { install(game, null); }

    void install(Game game, InstallProgress progress) throws IOException {
        synchronized (INSTALL_LOCK) {
            Game previous = active(game.id);
            if (previous != null && previous.version >= game.version) {
                if (previous.version == game.version && !previous.sha256.equals(game.sha256)) {
                    throw new IOException("A changed game package requires a new version");
                }
                return;
            }

            File gameDir = new File(gamesRoot, game.id);
            File releases = new File(gameDir, "releases");
            Files.createDirectories(releases.toPath());
            File installed = new File(releases, game.release());
            File stage = Files.createTempDirectory(gameDir.toPath(), ".stage-").toFile();
            try {
                if (!installed.isDirectory()) {
                    File archive = new File(stage, "pack.zip");
                    MessageDigest digest = sha256();
                    try (InputStream in = openPack(game);
                         OutputStream output = new java.security.DigestOutputStream(new FileOutputStream(archive), digest)) {
                        transfer(in, output, ARCHIVE_LIMIT, progress);
                    }
                    if (!hex(digest.digest()).equals(game.sha256)) throw new IOException("Game checksum did not match");
                    if (progress != null) progress.update(archive.length(), true);
                    File payload = new File(stage, "payload");
                    Files.createDirectory(payload.toPath());
                    unpack(archive, payload);
                    if (!new File(payload, game.entry).isFile()) throw new IOException("The game entry file is missing");
                    Files.move(payload.toPath(), installed.toPath(), StandardCopyOption.ATOMIC_MOVE);
                }
                if (!new File(installed, game.entry).isFile()) throw new IOException("Installed game is incomplete");
                atomicWrite(new File(gameDir, "active.json"), game.json().toString().getBytes(StandardCharsets.UTF_8));
                // Keep the preceding version available to a game already running in another activity.
                File[] dirs = releases.listFiles();
                if (dirs != null) for (File dir : dirs) {
                    if (!dir.equals(installed) && (previous == null || !dir.getName().equals(previous.release()))) discard(dir);
                }
            } catch (JSONException e) { throw new IOException("Could not save installed game metadata", e); }
            finally { discard(stage); }
        }
    }

    public static boolean isLocalOrigin(Uri uri) {
        if (uri == null || !"https".equals(uri.getScheme()) || uri.getPort() != -1 || uri.getUserInfo() != null) return false;
        String host = uri.getHost();
        return host != null && host.endsWith(SUFFIX) && validId(host.substring(0, host.length() - SUFFIX.length()));
    }

    private static String mime(String name) {
        String ext = name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT);
        switch (ext) {
            case "js": case "mjs": return "application/javascript";
            case "css": return "text/css";
            case "htm": case "html": return "text/html";
            case "json": case "map": return "application/json";
            case "wasm": return "application/wasm";
            case "svg": return "image/svg+xml";
            case "woff": return "font/woff";
            case "woff2": return "font/woff2";
            case "webp": return "image/webp";
            default:
                String type = MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext);
                return type == null ? "application/octet-stream" : type;
        }
    }

    private static WebResourceResponse missing() {
        return new WebResourceResponse("text/plain", "utf-8", 404, "Not Found",
                Collections.emptyMap(), new ByteArrayInputStream(new byte[0]));
    }

    public WebResourceResponse intercept(Uri uri) {
        if (!isLocalOrigin(uri)) return null;
        String host = uri.getHost();
        String id = host.substring(0, host.length() - SUFFIX.length());
        String path = uri.getPath();
        if (path == null || !path.startsWith("/")) return missing();
        try {
            File base;
            if (path.startsWith(RELEASE_PATH)) {
                int slash = path.indexOf('/', RELEASE_PATH.length());
                if (slash == -1) return missing();
                String release = path.substring(RELEASE_PATH.length(), slash);
                if (!release.matches("[1-9][0-9]{0,9}-[0-9a-f]{64}")) return missing();
                base = new File(new File(gamesRoot, id), "releases/" + release);
                path = path.substring(slash + 1);
            } else {
                base = installedDir(id);
                path = path.substring(1);
                if (path.isEmpty()) {
                    Game game = active(id);
                    if (game == null) return missing();
                    path = game.entry;
                }
            }
            if (!validPath(path)) return missing();
            File file = new File(base, path);
            if (!file.isFile()) return missing();
            String type = mime(file.getName());
            boolean text = type.startsWith("text/") || type.equals("application/javascript") || type.equals("application/json") || type.equals("image/svg+xml");
            Map<String, String> headers = new HashMap<>();
            headers.put("X-Content-Type-Options", "nosniff");
            headers.put("Cache-Control", "no-store");
            return new WebResourceResponse(type, text ? "utf-8" : null, 200, "OK", headers, new FileInputStream(file));
        } catch (IOException | IllegalArgumentException e) { return missing(); }
    }
}
