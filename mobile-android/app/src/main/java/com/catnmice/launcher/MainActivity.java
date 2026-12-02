package com.catnmice.launcher;

import android.Manifest;
import android.app.Activity;
import android.app.AlertDialog;
import android.content.ClipData;
import android.content.ClipboardManager;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.graphics.Typeface;
import android.graphics.drawable.GradientDrawable;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.text.InputType;
import android.view.Gravity;
import android.view.View;
import android.view.WindowInsets;
import android.widget.Button;
import android.widget.EditText;
import android.widget.LinearLayout;
import android.widget.ScrollView;
import android.widget.Switch;
import android.widget.TextView;
import android.widget.Toast;

import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class MainActivity extends Activity {
    private static final String PC_LOBBIES = "https://www.catnmice.com/lobby/lobby.html#live-lobbies";
    private static final String RELEASE = "https://raw.githubusercontent.com/Sean-Pereksta/Magic/codex/catnmice-android-v1-package/mobile-android/distribution/";
    private static final String[] TABS = {"Library", "Lobbies", "Host & Play"};
    private static final int NIGHT = 0xff101923, CARD = 0xff1c2b39, EDGE = 0xff375064,
            WHITE = 0xfff3f6f4, SOFT = 0xffb8c8d1, MINT = 0xff8ee3bd, INK = 0xff102d26;
    private final Handler handler = new Handler(Looper.getMainLooper());
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final List<GameStore.Game> games = new ArrayList<>();
    private GameStore store;
    private SharedPreferences preferences;
    private LinearLayout content, bottom, shell;
    private ScrollView scroll;
    private TextView status;
    private int tab;
    private int[] positions = new int[3];
    private boolean busy, visible, autoPlay;
    private String activityStatus = "", statusSignature = "", permissionGameId;

    @Override public void onCreate(Bundle saved) {
        super.onCreate(saved);
        store = new GameStore(this);
        preferences = getSharedPreferences("launcher", MODE_PRIVATE);
        if (saved != null) {
            tab = Math.min(2, Math.max(0, saved.getInt("tab")));
            int[] old = saved.getIntArray("positions");
            if (old != null && old.length == 3) positions = old;
            autoPlay = saved.getBoolean("autoPlay");
            permissionGameId = saved.getString("permissionGameId");
        }
        getWindow().setStatusBarColor(NIGHT);
        getWindow().setNavigationBarColor(NIGHT);
        shell = column();
        shell.setBackgroundColor(NIGHT);
        if (Build.VERSION.SDK_INT >= 30) {
            getWindow().setDecorFitsSystemWindows(false);
            shell.setOnApplyWindowInsetsListener((view, insets) -> {
                android.graphics.Insets bars = insets.getInsets(WindowInsets.Type.systemBars() | WindowInsets.Type.displayCutout());
                view.setPadding(bars.left, bars.top, bars.right, bars.bottom);
                return insets;
            });
        }
        LinearLayout top = row();
        top.setPadding(dp(18), dp(8), dp(12), dp(8));
        android.widget.ImageView mark = new android.widget.ImageView(this);
        mark.setImageResource(R.drawable.ic_launcher);
        mark.setImportantForAccessibility(View.IMPORTANT_FOR_ACCESSIBILITY_NO);
        top.addView(mark, new LinearLayout.LayoutParams(dp(38), dp(38)));
        TextView brand = text("CatnMice", 23, WHITE, true);
        brand.setPadding(dp(9), 0, 0, 0);
        top.addView(brand, new LinearLayout.LayoutParams(0, -2, 1));
        Button updates = button("Updates", false, v -> checkUpdate());
        top.addView(updates);
        shell.addView(top);
        scroll = new ScrollView(this);
        scroll.setFillViewport(true);
        content = column();
        content.setPadding(dp(18), dp(12), dp(18), dp(18));
        scroll.addView(content);
        shell.addView(scroll, new LinearLayout.LayoutParams(-1, 0, 1));
        status = text("", 14, MINT, false);
        status.setAccessibilityLiveRegion(View.ACCESSIBILITY_LIVE_REGION_POLITE);
        status.setPadding(dp(18), dp(4), dp(18), dp(8));
        shell.addView(status);
        bottom = row();
        bottom.setPadding(dp(8), dp(6), dp(8), dp(8));
        shell.addView(bottom);
        setContentView(shell);
        render();
        loadCatalog(false);
    }

    private void render() {
        content.removeAllViews();
        bottom.removeAllViews();
        for (int i = 0; i < TABS.length; i++) {
            final int index = i;
            Button btn = button(TABS[i], i == tab, v -> selectTab(index));
            btn.setSelected(i == tab);
            LinearLayout.LayoutParams p = new LinearLayout.LayoutParams(0, -2, 1);
            p.setMargins(dp(3), 0, dp(3), 0);
            bottom.addView(btn, p);
        }
        if (tab == 0) library();
        else if (tab == 1) lobbies();
        else hosting();
        status.setText(activityStatus);
        status.setVisibility(activityStatus.isEmpty() ? View.GONE : View.VISIBLE);
    }

    private void selectTab(int next) {
        if (tab == next) return;
        positions[tab] = scroll.getScrollY();
        tab = next;
        activityStatus = busy ? activityStatus : "";
        render();
        scroll.post(() -> scroll.scrollTo(0, positions[tab]));
    }

    private void library() {
        heading("Game library");
        LinearLayout online = card();
        online.addView(text("Online catalog", 22, WHITE, true));
        body(online, "Play from the full CatnMice web catalog inside the launcher. An internet connection is required. Touch and controller support vary by game.");
        action(online, "Browse online catalog", false, v -> GameActivity.openNetwork(this,
                "https://www.catnmice.com/lobby/lobby.html#game-library", true));
        TextView local = text(games.isEmpty() ? "Downloadable games" : "Downloadable games (" + games.size() + ")", 22, WHITE, true);
        local.setPadding(0, dp(13), 0, dp(1));
        content.addView(local);
        body(content, "Install these mobile games for offline play.");
        LinearLayout filters = row();
        Switch installedOnly = new Switch(this);
        installedOnly.setText("Installed games only");
        installedOnly.setTextSize(14);
        installedOnly.setTextColor(SOFT);
        installedOnly.setMinimumHeight(dp(48));
        installedOnly.setSwitchPadding(dp(6));
        boolean filter = preferences.getBoolean("installedOnly", false);
        installedOnly.setChecked(filter);
        installedOnly.setOnCheckedChangeListener((btn, checked) -> {
            preferences.edit().putBoolean("installedOnly", checked).apply();
            render();
        });
        filters.addView(installedOnly, new LinearLayout.LayoutParams(0, -2, 1));
        Button refresh = button("Refresh", false, v -> loadCatalog(true));
        refresh.setEnabled(!busy);
        filters.addView(refresh);
        content.addView(filters);
        int shown = 0;
        for (GameStore.Game game : games) {
            int current = store.installedVersion(game.id);
            if (filter && current <= 0) continue;
            shown++;
            LinearLayout card = card();
            TextView meta = text(current > 0 ? "INSTALLED  ·  V" + current : "AVAILABLE  ·  V" + game.version, 11, MINT, true);
            meta.setLetterSpacing(.08f);
            card.addView(meta);
            card.addView(text(game.title, 23, WHITE, true));
            body(card, game.description);
            if (current > 0) {
                action(card, "Play", true, v -> GameActivity.openInstalled(this, game.id, game.title))
                        .setContentDescription("Play " + game.title);
            }
            if (current < game.version) {
                Button get = action(card, current <= 0 ? "Download" : "Update game", current <= 0, v -> install(game));
                get.setContentDescription((current <= 0 ? "Download " : "Update ") + game.title);
                get.setEnabled(!busy);
            }
            if (game.host) action(card, "Host this game", false, v -> selectTab(2));
            if ("orbitbloom".equals(game.id)) {
                action(card, "Join a PC-hosted game", false, v ->
                        GameActivity.openNetwork(this, PC_LOBBIES + "/orbitbloom", true));
            }
        }
        if (shown == 0 && !busy) body(content, filter ? "No installed games yet. Turn off the filter to browse the library."
                : "The game library could not be loaded. Tap Refresh to try again.");
    }

    private void lobbies() {
        heading("Join a lobby");
        LinearLayout pc = card();
        pc.addView(text("Live lobbies", 23, WHITE, true));
        body(pc, "Find a game hosted by the CatnMice PC Server Manager and join an open seat.");
        action(pc, "Open live lobbies", true, v -> GameActivity.openNetwork(this, PC_LOBBIES, true));
        LinearLayout invite = card();
        invite.addView(text("Have an invitation?", 21, WHITE, true));
        body(invite, "Paste the link from your host. Local Wi-Fi links work while you are on the same network.");
        action(invite, "Join with a link", false, v -> askAddress(false));
    }

    private void hosting() {
        heading("Host & Play");
        HostService.Snapshot state = HostService.state();
        if ("running".equals(state.phase) || "starting".equals(state.phase)) {
            LinearLayout live = card();
            boolean running = "running".equals(state.phase);
            live.addView(text(running ? "Server running" : "Starting server…", 23, MINT, true));
            if (state.message != null && !state.message.isEmpty()) body(live, state.message);
            if (running) {
                if (state.roomCode != null && !state.roomCode.isEmpty()) body(live, "Room code   " + state.roomCode);
                body(live, "Connected players   " + state.players);
                action(live, "Play on this phone", true, v -> GameActivity.openNetwork(this, state.localUrl, false));
                addInvite(live, "Wi-Fi invitation", state.lanUrl);
                addInvite(live, "Internet invitation", state.tunnelUrl);
                action(live, "Connect a Cloudflare Tunnel", false, v -> askAddress(true));
                if (state.tunnelUrl != null && !state.tunnelUrl.isEmpty()) {
                    if (state.directoryCode != null && !state.directoryCode.isEmpty()) {
                        body(live, "Live Lobbies code   " + state.directoryCode);
                    }
                    action(live, state.publicRequested ? "Remove public listing" : "List in CatnMice Live Lobbies",
                            false, v -> HostService.setPublicListing(this, !state.publicRequested));
                }
            }
            action(live, "Stop server", false, v -> new AlertDialog.Builder(this)
                    .setTitle("Stop this server?").setMessage("Connected players will leave the room.")
                    .setPositiveButton("Stop server", (dialog, which) -> {
                        autoPlay = false;
                        HostService.stop(this);
                    }).setNegativeButton("Keep playing", null).show());
            return;
        }
        LinearLayout intro = card();
        intro.addView(text("Phone hosting · Prototype", 21, WHITE, true));
        body(intro, "Host and play on this phone. Guests join with its Wi-Fi invitation. Screen-lock reliability can vary by phone.");
        if ("error".equals(state.phase)) body(intro, state.message);
        for (GameStore.Game game : games) {
            if (!game.host) continue;
            LinearLayout card = card();
            card.addView(text(game.title, 23, WHITE, true));
            body(card, "The server runs separately from the game. Return here or use the notification to stop it.");
            action(card, "Start host & play", true, v -> permissionThenHost(game)).setEnabled(!busy);
        }
        action(content, "Join a PC-hosted lobby", false, v -> GameActivity.openNetwork(this, PC_LOBBIES, true));
    }

    private void addInvite(LinearLayout target, String label, String url) {
        if (url == null || url.isEmpty()) return;
        TextView invite = text(label + "\n" + url, 15, WHITE, false);
        invite.setTextIsSelectable(true);
        invite.setPadding(0, dp(12), 0, dp(6));
        target.addView(invite);
        LinearLayout buttons = row();
        action(buttons, "Copy link", false, v -> {
            ClipboardManager clipboard = (ClipboardManager) getSystemService(CLIPBOARD_SERVICE);
            clipboard.setPrimaryClip(ClipData.newPlainText(label, url));
            if (Build.VERSION.SDK_INT < 33) Toast.makeText(this, "Link copied", Toast.LENGTH_SHORT).show();
        });
        action(buttons, "Share link", false, v -> {
            Intent send = new Intent(Intent.ACTION_SEND).setType("text/plain").putExtra(Intent.EXTRA_TEXT, url);
            startActivity(Intent.createChooser(send, label));
        });
        target.addView(buttons);
    }

    private void askAddress(boolean tunnel) {
        EditText input = new EditText(this);
        input.setSingleLine(true);
        input.setTextColor(0xff18222d);
        input.setHintTextColor(0xff697b81);
        input.setInputType(InputType.TYPE_CLASS_TEXT | InputType.TYPE_TEXT_VARIATION_URI);
        input.setHint(tunnel ? "https://your-host.trycloudflare.com" : "Paste invitation link");
        LinearLayout panel = column();
        panel.setPadding(dp(22), dp(8), dp(22), 0);
        panel.addView(input);
        if (tunnel) {
            String lan = HostService.state().lanUrl;
            String authority = lan == null || lan.isEmpty() ? null : Uri.parse(lan).getEncodedAuthority();
            if (authority != null && authority.matches("[A-Za-z0-9.:\\[\\]-]+")) {
                String cmd = "cloudflared tunnel --url http://" + authority;
                Button copy = action(panel, "Copy tunnel command for PC", false, v -> {
                    ClipboardManager clipboard = (ClipboardManager) getSystemService(CLIPBOARD_SERVICE);
                    clipboard.setPrimaryClip(ClipData.newPlainText("Cloudflare Tunnel command", cmd));
                    Toast.makeText(this, "Command copied", Toast.LENGTH_SHORT).show();
                });
                copy.setContentDescription("Copy cloudflared command for a PC on the same Wi-Fi");
            }
        }
        AlertDialog dialog = new AlertDialog.Builder(this, android.R.style.Theme_Material_Light_Dialog_Alert)
                .setTitle(tunnel ? "Connect a Cloudflare Tunnel" : "Join by invitation")
                .setMessage(tunnel ? "Run cloudflared on a PC on the same Wi-Fi and paste its HTTPS address. The tunnel must forward to this phone’s port "
                        + HostService.state().port + ". The launcher checks that it reaches this room." : "Enter the full invitation from your host.")
                .setView(panel).setPositiveButton(tunnel ? "Verify tunnel" : "Join", null)
                .setNegativeButton("Cancel", null).create();
        dialog.setOnShowListener(d -> dialog.getButton(AlertDialog.BUTTON_POSITIVE).setOnClickListener(v -> {
            String raw = input.getText().toString().trim();
            Uri uri = Uri.parse(raw);
            if (!GameActivity.validNetworkUrl(uri) || (tunnel && !"https".equalsIgnoreCase(uri.getScheme()))) {
                input.setError(tunnel ? "Enter an HTTPS tunnel address" : "Enter an HTTPS link or a local Wi-Fi HTTP link");
                return;
            }
            dialog.dismiss();
            if (tunnel) HostService.verifyTunnel(this, raw);
            else GameActivity.openNetwork(this, raw, false);
        }));
        dialog.show();
    }

    private void permissionThenHost(GameStore.Game game) {
        if (Build.VERSION.SDK_INT >= 33 && checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
            permissionGameId = game.id;
            requestPermissions(new String[]{Manifest.permission.POST_NOTIFICATIONS}, 25);
        } else startHost(game);
    }

    @Override public void onRequestPermissionsResult(int request, String[] perms, int[] grants) {
        super.onRequestPermissionsResult(request, perms, grants);
        if (request != 25) return;
        String id = permissionGameId;
        permissionGameId = null;
        if (grants.length == 0 || grants[0] != PackageManager.PERMISSION_GRANTED) {
            new AlertDialog.Builder(this).setTitle("Enable the server notification")
                    .setMessage("Allow notifications to see the server status and stop it while playing.")
                    .setPositiveButton("Open settings", (dialog, which) -> startActivity(new Intent(
                            android.provider.Settings.ACTION_APP_NOTIFICATION_SETTINGS)
                            .putExtra(android.provider.Settings.EXTRA_APP_PACKAGE, getPackageName())))
                    .setNegativeButton("Join a PC lobby", (dialog, which) -> selectTab(1)).show();
            return;
        }
        for (GameStore.Game game : games) if (game.id.equals(id)) { startHost(game); return; }
    }

    private void startHost(GameStore.Game game) {
        task("Preparing " + game.title + "…", () -> {
            if (store.installedVersion(game.id) < game.version) store.install(game);
            return store.installedDir(game.id);
        }, dir -> {
            if (!visible) {
                activityStatus = "Game ready. Return to Host & Play to start the server.";
                render();
                return;
            }
            try {
                autoPlay = true;
                HostService.start(this, dir);
                activityStatus = "Opening the room…";
                render();
            } catch (RuntimeException error) {
                autoPlay = false;
                alert("Could not start the server", message(error));
            }
        });
    }

    private final Runnable monitor = new Runnable() {
        @Override public void run() {
            if (!visible || isFinishing()) return;
            HostService.Snapshot s = HostService.state();
            String key = s.phase + "|" + s.message + "|" + s.players + "|" + s.lanUrl + "|" + s.tunnelUrl + "|" + s.localUrl + "|" + s.publicRequested + "|" + s.directoryCode;
            if (!key.equals(statusSignature)) {
                statusSignature = key;
                if (tab == 2) render();
            }
            if (autoPlay && "running".equals(s.phase) && s.localUrl != null && !s.localUrl.isEmpty()) {
                autoPlay = false;
                activityStatus = "";
                GameActivity.openNetwork(MainActivity.this, s.localUrl, false);
            } else if (autoPlay && "error".equals(s.phase)) {
                autoPlay = false;
                activityStatus = s.message;
                render();
            }
            handler.postDelayed(this, 650);
        }
    };

    private void loadCatalog(boolean remote) {
        task(remote ? "Checking for game updates…" : "Loading games…", () -> remote ? store.refresh() : store.games(), list -> {
            games.clear();
            games.addAll(list);
            activityStatus = remote ? "Library refreshed" : "";
            render();
        });
    }

    private void install(GameStore.Game game) {
        task("Installing " + game.title + "…", () -> { store.install(game); return game.title; }, title -> {
            activityStatus = title + " is ready to play";
            render();
        });
    }

    private void checkUpdate() {
        task("Checking launcher version…", () -> {
            HttpURLConnection conn = (HttpURLConnection) new URL(RELEASE + "launcher.json").openConnection();
            conn.setConnectTimeout(8000);
            conn.setReadTimeout(10000);
            conn.setInstanceFollowRedirects(false);
            try {
                if (conn.getResponseCode() != 200) throw new java.io.IOException("The launcher update channel is unavailable. Try again later.");
                try (BufferedReader in = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
                    StringBuilder data = new StringBuilder();
                    char[] buffer = new char[512];
                    int n;
                    while ((n = in.read(buffer)) != -1) {
                        if (data.length() + n > 8192) throw new java.io.IOException("Unexpected update response.");
                        data.append(buffer, 0, n);
                    }
                    return new JSONObject(data.toString());
                }
            } finally { conn.disconnect(); }
        }, info -> {
            try {
                int available = info.getInt("versionCode");
                String name = info.getString("versionName");
                int installed = getPackageManager().getPackageInfo(getPackageName(), 0).versionCode;
                if (available <= installed) {
                    alert("Launcher is up to date", "Installed version " + getPackageManager().getPackageInfo(getPackageName(), 0).versionName);
                } else new AlertDialog.Builder(this).setTitle("Launcher " + name + " is available")
                        .setMessage("Download the signed APK and choose Update in Android to keep your installed games, saves and settings.")
                        .setPositiveButton("Download update", (dialog, which) -> {
                            try { startActivity(new Intent(Intent.ACTION_VIEW, Uri.parse(RELEASE + "CatnMice-Launcher.apk"))); }
                            catch (RuntimeException noBrowser) { alert("Download unavailable", "Open this link in your browser:\n" + RELEASE + "CatnMice-Launcher.apk"); }
                        }).setNegativeButton("Later", null).show();
            } catch (Exception err) { alert("Could not check for updates", message(err)); }
        });
    }

    private interface Done<T> { void accept(T result); }
    private <T> void task(String caption, Callable<T> job, Done<T> done) {
        if (busy) { Toast.makeText(this, activityStatus, Toast.LENGTH_SHORT).show(); return; }
        busy = true;
        activityStatus = caption;
        render();
        worker.execute(() -> {
            try {
                T result = job.call();
                runOnUiThread(() -> {
                    if (isFinishing() || isDestroyed()) return;
                    busy = false;
                    activityStatus = "";
                    render();
                    done.accept(result);
                });
            } catch (Exception error) {
                runOnUiThread(() -> {
                    if (isFinishing() || isDestroyed()) return;
                    busy = false;
                    activityStatus = message(error);
                    render();
                });
            }
        });
    }

    private static String message(Throwable error) {
        return error.getMessage() == null ? "The operation could not finish. Try again." : error.getMessage();
    }
    private void alert(String title, String detail) {
        if (!isFinishing()) new AlertDialog.Builder(this).setTitle(title).setMessage(detail).setPositiveButton("OK", null).show();
    }
    private LinearLayout column() {
        LinearLayout l = new LinearLayout(this);
        l.setOrientation(LinearLayout.VERTICAL);
        return l;
    }
    private LinearLayout row() {
        LinearLayout l = new LinearLayout(this);
        l.setOrientation(LinearLayout.HORIZONTAL);
        l.setGravity(Gravity.CENTER_VERTICAL);
        return l;
    }
    private int dp(int value) { return Math.round(value * getResources().getDisplayMetrics().density); }
    private GradientDrawable tile(int color, int radius, int stroke) {
        GradientDrawable bg = new GradientDrawable();
        bg.setColor(color);
        bg.setCornerRadius(dp(radius));
        if (stroke != 0) bg.setStroke(dp(1), stroke);
        return bg;
    }
    private TextView text(String value, int size, int color, boolean bold) {
        TextView t = new TextView(this);
        t.setText(value);
        t.setTextColor(color);
        t.setTextSize(size);
        if (bold) t.setTypeface(Typeface.create("sans-serif-medium", Typeface.NORMAL));
        t.setIncludeFontPadding(true);
        return t;
    }
    private void heading(String value) {
        TextView h = text(value, 32, WHITE, true);
        h.setPadding(0, 0, 0, dp(10));
        if (Build.VERSION.SDK_INT >= 28) h.setAccessibilityHeading(true);
        content.addView(h);
    }
    private void body(LinearLayout parent, String value) {
        TextView t = text(value, 15, SOFT, false);
        t.setPadding(0, dp(4), 0, dp(5));
        t.setLineSpacing(dp(2), 1f);
        parent.addView(t);
    }
    private LinearLayout card() {
        LinearLayout card = column();
        card.setPadding(dp(17), dp(15), dp(17), dp(15));
        card.setBackground(tile(CARD, 16, EDGE));
        LinearLayout.LayoutParams p = new LinearLayout.LayoutParams(-1, -2);
        p.setMargins(0, dp(6), 0, dp(7));
        content.addView(card, p);
        return card;
    }
    private Button button(String label, boolean primary, View.OnClickListener click) {
        Button b = new Button(this);
        b.setText(label);
        b.setTextSize(14);
        b.setAllCaps(false);
        b.setTextColor(primary ? INK : WHITE);
        b.setBackground(new android.graphics.drawable.RippleDrawable(
                android.content.res.ColorStateList.valueOf(0x447fbeac), tile(primary ? MINT : CARD, 11, primary ? 0 : EDGE), null));
        b.setMinHeight(dp(46));
        b.setMinimumHeight(dp(46));
        b.setMinWidth(0);
        b.setMinimumWidth(0);
        b.setPadding(dp(10), dp(5), dp(10), dp(5));
        b.setOnClickListener(click);
        return b;
    }
    private Button action(LinearLayout parent, String label, boolean primary, View.OnClickListener listener) {
        Button b = button(label, primary, listener);
        LinearLayout.LayoutParams p = new LinearLayout.LayoutParams(parent.getOrientation() == LinearLayout.HORIZONTAL ? 0 : -1, -2);
        if (parent.getOrientation() == LinearLayout.HORIZONTAL) { p.weight = 1; p.setMargins(0, dp(7), dp(4), 0); }
        else p.setMargins(0, dp(7), 0, 0);
        parent.addView(b, p);
        return b;
    }

    @Override protected void onResume() {
        super.onResume();
        visible = true;
        handler.removeCallbacks(monitor);
        handler.post(monitor);
    }
    @Override protected void onPause() {
        visible = false;
        handler.removeCallbacks(monitor);
        super.onPause();
    }
    @Override protected void onSaveInstanceState(Bundle out) {
        super.onSaveInstanceState(out);
        out.putInt("tab", tab);
        positions[tab] = scroll.getScrollY();
        out.putIntArray("positions", positions);
        out.putBoolean("autoPlay", autoPlay);
        out.putString("permissionGameId", permissionGameId);
    }
    @Override protected void onDestroy() {
        handler.removeCallbacks(monitor);
        worker.shutdown();
        super.onDestroy();
    }
}
