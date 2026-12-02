package com.catnmice.launcher;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.net.ConnectivityManager;
import android.net.LinkAddress;
import android.net.LinkProperties;
import android.net.Network;
import android.net.NetworkCapabilities;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.Handler;
import android.os.IBinder;
import android.os.Looper;
import android.os.PowerManager;
import android.util.Log;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.BindException;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.net.ssl.HttpsURLConnection;

/** Owns the listening socket independently of any launcher or game Activity. */
public final class HostService extends Service {
    public static final String ACTION_STATUS = "com.catnmice.launcher.HOST_STATUS";
    public static final int PREFERRED_PORT = 43137;
    private static final String START = "com.catnmice.launcher.START_HOST";
    private static final String STOP = "com.catnmice.launcher.STOP_HOST";
    private static final String PUBLIC = "com.catnmice.launcher.SET_LISTING";
    private static final String VERIFY = "com.catnmice.launcher.VERIFY_TUNNEL";
    private static final String CHANNEL = "catnmice_host";
    private static final int NOTICE = 43137;
    private static final int SAMPLE_MS = 3000;

    public static final class Snapshot {
        public final String phase, message, localUrl, lanUrl, tunnelUrl, roomCode;
        public final int players, port;
        public final boolean publicRequested;
        public final String directoryCode;
        private Snapshot(String phase, String message, String localUrl, String lanUrl,
                         String tunnelUrl, String roomCode, int players, int port,
                         boolean publicRequested, String directoryCode) {
            this.publicRequested = publicRequested;
            this.directoryCode = directoryCode;
            this.phase = phase;
            this.message = message;
            this.localUrl = localUrl;
            this.lanUrl = lanUrl;
            this.tunnelUrl = tunnelUrl;
            this.roomCode = roomCode;
            this.players = players;
            this.port = port;
        }
        private static Snapshot idle(String phase, String message) {
            return new Snapshot(phase, message, "", "", "", "", 0, 0, false, "");
        }
        private boolean matches(Snapshot other) {
            return publicRequested == other.publicRequested && directoryCode.equals(other.directoryCode)
                    && players == other.players && port == other.port && phase.equals(other.phase)
                    && message.equals(other.message) && localUrl.equals(other.localUrl)
                    && lanUrl.equals(other.lanUrl) && tunnelUrl.equals(other.tunnelUrl)
                    && roomCode.equals(other.roomCode);
        }
    }

    private static volatile Snapshot latest = Snapshot.idle("stopped", "Server stopped");
    private final Handler main = new Handler(Looper.getMainLooper());
    // Opening/closing is serialized. A rapid Stop followed by Start releases the previous port first.
    private static final ExecutorService lifecycle = Executors.newSingleThreadExecutor();
    private final ExecutorService verification = Executors.newSingleThreadExecutor();
    private Future<?> probe;
    private int generation, probeNumber;
    private GameServer server;
    private ManagedDirectory directory;
    private String directoryCode = "";
    private int listingGeneration;
    private boolean starting, closing, foreground;
    private String verifiedUrl = "", hostMessage = "Lobby is open";
    private PowerManager.WakeLock cpuLock;
    private WifiManager.WifiLock wifiLock;

    public static Snapshot state() { return latest; }

    public static void start(Context context, File installedGameDir) {
        Objects.requireNonNull(installedGameDir, "Install the game before hosting.");
        context.startForegroundService(new Intent(context, HostService.class).setAction(START)
                .putExtra("game", installedGameDir.getAbsolutePath()));
    }

    public static void stop(Context context) {
        context.stopService(new Intent(context, HostService.class));
    }

    public static void verifyTunnel(Context context, String baseUrl) {
        if ("running".equals(latest.phase)) {
            context.startService(new Intent(context, HostService.class).setAction(VERIFY)
                    .putExtra("origin", baseUrl));
        }
    }

    public static void setPublicListing(Context context, boolean enabled) {
        if ("running".equals(latest.phase)) context.startService(new Intent(context, HostService.class)
                .setAction(PUBLIC).putExtra("enabled", enabled));
    }

    @Override public void onCreate() {
        super.onCreate();
        NotificationChannel channel = new NotificationChannel(CHANNEL, "Game server",
                NotificationManager.IMPORTANCE_LOW);
        channel.setDescription("Active CatnMice multiplayer host and Stop Server control");
        channel.setShowBadge(false);
        getSystemService(NotificationManager.class).createNotificationChannel(channel);
    }

    @Override public int onStartCommand(Intent intent, int flags, int startId) {
        String action = intent == null ? null : intent.getAction();
        if (START.equals(action)) {
            if (!starting && server == null && !closing) open(intent.getStringExtra("game"));
        } else if (PUBLIC.equals(action) && server != null) {
            configureListing(intent.getBooleanExtra("enabled", false));
        } else if (VERIFY.equals(action) && server != null) {
            validateTunnel(intent.getStringExtra("origin"));
        } else if (STOP.equals(action) || server == null && !starting) {
            end("stopped", "Server stopped");
            stopSelf();
        }
        return START_NOT_STICKY;
    }

    private void open(String path) {
        int session = ++generation;
        starting = true;
        try {
            Notification notice = notification("Opening lobby…");
            if (Build.VERSION.SDK_INT >= 29) {
                startForeground(NOTICE, notice, ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE);
            } else {
                startForeground(NOTICE, notice);
            }
            foreground = true;
            publish(Snapshot.idle("starting", "Opening lobby…"));
            holdLocks();
        } catch (RuntimeException error) {
            fail(error);
            return;
        }
        lifecycle.execute(() -> {
            GameServer candidate = null;
            try {
                if (path == null) throw new IOException("Game package is missing.");
                File directory = new File(path);
                candidate = new GameServer(directory);
                try {
                    candidate.start(PREFERRED_PORT);
                } catch (BindException busy) {
                    candidate.close();
                    candidate = new GameServer(directory);
                    candidate.start();
                }
                GameServer ready = candidate;
                main.post(() -> {
                    if (session != generation || closing) {
                        lifecycle.execute(ready::close);
                        return;
                    }
                    starting = false;
                    server = ready;
                    // The code is a private invite. Keep it out of device logs.
                    Log.i("CatnMiceHost", "ready port=" + ready.getPort());
                    sample.run();
                });
            } catch (Exception error) {
                if (candidate != null) candidate.close();
                main.post(() -> { if (session == generation && !closing) fail(error); });
            }
        });
    }

    private void fail(Exception error) {
        String detail = error.getMessage();
        end("error", "Could not host" + (detail == null ? "." : ": " + detail)
                + " You can still join a PC lobby.");
        stopSelf();
    }

    private void holdLocks() {
        PowerManager power = getSystemService(PowerManager.class);
        cpuLock = power.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "CatnMice:LocalGameHost");
        cpuLock.setReferenceCounted(false);
        cpuLock.acquire();
        WifiManager wifi = getApplicationContext().getSystemService(WifiManager.class);
        if (wifi != null) {
            wifiLock = wifi.createWifiLock(WifiManager.WIFI_MODE_FULL_HIGH_PERF, "CatnMice:LocalGameHost");
            wifiLock.setReferenceCounted(false);
            wifiLock.acquire();
        }
    }

    private final Runnable sample = new Runnable() {
        @Override public void run() {
            if (server == null || closing) return;
            publishRunning();
            main.postDelayed(this, SAMPLE_MS);
        }
    };

    private void publishRunning() {
        GameServer host = server;
        if (host == null) return;
        String suffix = ":" + host.getPort() + host.getJoinPath();
        String address = lanAddress();
        String status = address.isEmpty() && "Lobby is open".equals(hostMessage)
                ? "Server is ready on this phone. Connect to Wi-Fi to invite friends, or join a PC lobby."
                : hostMessage;
        publish(new Snapshot("running", status, "http://127.0.0.1" + suffix,
                address.isEmpty() ? "" : "http://" + address + suffix,
                verifiedUrl, host.getCode(), host.getPlayerCount(), host.getPort(), directory != null, directoryCode));
    }

    /** Avoid advertising a cellular or VPN address as a local Wi-Fi address. */
    private String lanAddress() {
        ConnectivityManager connectivity = getSystemService(ConnectivityManager.class);
        if (connectivity == null) return "";
        String ipv6 = "";
        try {
            for (Network network : connectivity.getAllNetworks()) {
                NetworkCapabilities caps = connectivity.getNetworkCapabilities(network);
                if (caps == null || !(caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)
                        || caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET))) continue;
                LinkProperties links = connectivity.getLinkProperties(network);
                if (links == null) continue;
                for (LinkAddress link : links.getLinkAddresses()) {
                    InetAddress address = link.getAddress();
                    if (address.isLoopbackAddress() || address.isLinkLocalAddress()
                            || address.isAnyLocalAddress()) continue;
                    if (address instanceof Inet4Address) return address.getHostAddress();
                    if (address instanceof Inet6Address) {
                        ipv6 = "[" + address.getHostAddress().split("%", 2)[0] + "]";
                    }
                }
            }
        } catch (RuntimeException unavailable) {
            return "";
        }
        return ipv6;
    }

    private void publish(Snapshot next) {
        if (latest.matches(next)) return;
        latest = next;
        if (foreground && "running".equals(next.phase)) {
            String count = next.players + (next.players == 1 ? " player" : " players");
            String availability = !next.tunnelUrl.isEmpty() ? "Internet lobby open" :
                    next.lanUrl.isEmpty() ? "Server running" : "Local lobby open";
            getSystemService(NotificationManager.class).notify(NOTICE,
                    notification(availability + " · " + count));
        }
        sendBroadcast(new Intent(ACTION_STATUS).setPackage(getPackageName()));
    }

    private Notification notification(String text) {
        PendingIntent manager = PendingIntent.getActivity(this, 1,
                new Intent(this, MainActivity.class).setFlags(Intent.FLAG_ACTIVITY_CLEAR_TOP
                        | Intent.FLAG_ACTIVITY_SINGLE_TOP), PendingIntent.FLAG_IMMUTABLE);
        PendingIntent stop = PendingIntent.getService(this, 2, new Intent(this, HostService.class)
                .setAction(STOP), PendingIntent.FLAG_IMMUTABLE);
        return new Notification.Builder(this, CHANNEL)
                .setSmallIcon(android.R.drawable.stat_sys_upload)
                .setCategory(Notification.CATEGORY_SERVICE)
                .setContentTitle("CatnMice game server")
                .setContentText(text)
                .setContentIntent(manager)
                .setOnlyAlertOnce(true)
                .setOngoing(true)
                .addAction(new Notification.Action.Builder(null, "Stop Server", stop).build())
                .build();
    }

    private void closeDirectory() {
        ++listingGeneration;
        if (server != null) server.setPublicListing(false);
        if (directory != null) directory.close();
        directory = null;
        directoryCode = "";
    }

    private void configureListing(boolean enabled) {
        if (!enabled) {
            closeDirectory();
            hostMessage = "Public listing off. Friends can use your invitation.";
        } else if (directory == null) {
            String origin = verifiedUrl.isEmpty() ? "" :
                    verifiedUrl.substring(0, verifiedUrl.length() - server.getJoinPath().length());
            if (!ManagedDirectory.supports(origin)) {
                hostMessage = "Live Lobbies requires a verified trycloudflare.com quick tunnel. Other tunnels support direct invitations.";
            } else {
                final int version = ++listingGeneration;
                server.setPublicListing(true);
                directory = new ManagedDirectory(this, server, origin, (code, message) -> main.post(() -> {
                    if (version != listingGeneration || closing || server == null) return;
                    directoryCode = code;
                    hostMessage = message;
                    publishRunning();
                }));
                hostMessage = "Registering this room with CatnMice Live Lobbies…";
                directory.start();
            }
        }
        publishRunning();
    }

    private void validateTunnel(String input) {
        GameServer host = server;
        if (host == null) return;
        closeDirectory();
        final int request = ++probeNumber;
        if (probe != null) probe.cancel(true);
        verifiedUrl = "";
        hostMessage = "Checking the tunnel against this lobby…";
        publishRunning();
        probe = verification.submit(() -> {
            String verified = "", result;
            try {
                URI origin = new URI(input == null ? "" : input.trim());
                if (!"https".equalsIgnoreCase(origin.getScheme()) || origin.getHost() == null
                        || origin.getRawUserInfo() != null || origin.getRawQuery() != null
                        || origin.getRawFragment() != null || !(origin.getPath().isEmpty()
                        || "/".equals(origin.getPath()))) {
                    throw new IOException("Enter the HTTPS origin of the tunnel.");
                }
                String room = origin.getScheme() + "://" + origin.getRawAuthority() + host.getJoinPath();
                verifyProbe(new URL(room + "probe"), host.getInstanceToken());
                verified = room;
                result = "Tunnel verified. Friends can use the internet link.";
            } catch (Exception error) {
                result = "Tunnel check failed. Point the tunnel at port " + host.getPort()
                        + " and confirm the HTTPS address. Local play is still available.";
            }
            String url = verified, message = result;
            main.post(() -> {
                if (server != host || request != probeNumber || closing) return;
                verifiedUrl = url;
                hostMessage = message;
                publishRunning();
            });
        });
    }

    static void verifyProbe(URL url, String token) throws IOException {
        HttpsURLConnection connection = (HttpsURLConnection) url.openConnection();
        try {
            connection.setInstanceFollowRedirects(false);
            connection.setUseCaches(false);
            connection.setRequestProperty("Cache-Control", "no-cache");
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(5000);
            if (connection.getResponseCode() != 200) throw new IOException("Tunnel is unavailable.");
            byte[] expected = token.getBytes(StandardCharsets.US_ASCII);
            try (InputStream stream = connection.getInputStream()) {
                ByteArrayOutputStream sample = new ByteArrayOutputStream();
                int value;
                while (sample.size() <= expected.length && (value = stream.read()) != -1) sample.write(value);
                if (!MessageDigest.isEqual(expected, sample.toByteArray()))
                    throw new IOException("Tunnel is connected to a different server.");
            }
        } finally {
            connection.disconnect();
        }
    }

    private void end(String phase, String message) {
        if (closing) return;
        closing = true;
        ++generation;
        ++probeNumber;
        main.removeCallbacks(sample);
        if (probe != null) probe.cancel(true);
        verification.shutdownNow();
        closeDirectory();
        GameServer active = server;
        server = null;
        if (active != null) lifecycle.execute(active::close);
        if (wifiLock != null && wifiLock.isHeld()) wifiLock.release();
        if (cpuLock != null && cpuLock.isHeld()) cpuLock.release();
        if (foreground) stopForeground(STOP_FOREGROUND_REMOVE);
        foreground = false;
        publish(Snapshot.idle(phase, message));
    }

    @Override public void onDestroy() {
        end("stopped", "Server stopped");
        super.onDestroy();
    }

    @Override public IBinder onBind(Intent intent) { return null; }
}
