package com.catnmice.launcher;

import android.app.Activity;
import android.app.AlertDialog;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ApplicationInfo;
import android.graphics.Color;
import android.net.Uri;
import android.os.Bundle;
import android.view.View;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceError;
import android.webkit.WebResourceRequest;
import android.webkit.WebResourceResponse;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;

import java.io.ByteArrayInputStream;
import java.util.Locale;

/** Native storage is exposed only as read-only files on the installed game's HTTPS origin. */
public final class GameActivity extends Activity {
    private GameStore store;
    private Uri initial;
    private boolean installed;
    private boolean directory;
    private WebView web;
    private boolean errorVisible;

    static void openInstalled(Context context, String id, String title) {
        context.startActivity(new Intent(context, GameActivity.class)
                .putExtra("gameId", id).putExtra("title", title));
    }

    static void openNetwork(Context context, String url, boolean pcDirectory) {
        context.startActivity(new Intent(context, GameActivity.class)
                .putExtra("url", url).putExtra("directory", pcDirectory));
    }

    @Override public void onCreate(Bundle saved) {
        super.onCreate(saved);
        String game = getIntent().getStringExtra("gameId");
        try {
            store = new GameStore(this);
            installed = game != null;
            directory = !installed && getIntent().getBooleanExtra("directory", false);
            String address = getIntent().getStringExtra("url");
            initial = installed ? store.playUri(game) : Uri.parse(address == null ? "" : address);
            if (!(installed ? GameStore.isLocalOrigin(initial) : validNetworkUrl(initial))) {
                throw new IllegalArgumentException("Invalid game address");
            }
        } catch (Exception problem) {
            new AlertDialog.Builder(this).setTitle("Game unavailable")
                    .setMessage("Return to the library and install the game, or open a valid lobby invitation.")
                    .setPositiveButton("Back", (dialog, which) -> finish()).setOnCancelListener(dialog -> finish()).show();
            return;
        }
        String title = getIntent().getStringExtra("title");
        setTitle(title != null ? title : (directory ? "Live lobbies" : "CatnMice room"));
        if (!directory) immersive();
        web = new WebView(this);
        web.setBackgroundColor(Color.rgb(14, 21, 33));
        boolean debug = (getApplicationInfo().flags & ApplicationInfo.FLAG_DEBUGGABLE) != 0;
        WebView.setWebContentsDebuggingEnabled(debug);
        WebSettings settings = web.getSettings();
        settings.setJavaScriptEnabled(true);
        settings.setDomStorageEnabled(true);
        settings.setAllowFileAccess(false);
        settings.setAllowContentAccess(false);
        settings.setAllowFileAccessFromFileURLs(false);
        settings.setAllowUniversalAccessFromFileURLs(false);
        settings.setMixedContentMode(WebSettings.MIXED_CONTENT_NEVER_ALLOW);
        settings.setUseWideViewPort(true);
        settings.setLoadWithOverviewMode(true);
        settings.setMediaPlaybackRequiresUserGesture(true);
        web.setWebChromeClient(new WebChromeClient());
        web.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri url = request.getUrl();
                if (!request.isForMainFrame()) {
                    return installed ? !sameOrigin(url, initial) : !validNetworkUrl(url);
                }
                if (installed) return !sameOrigin(url, initial);
                if (!validNetworkUrl(url)) return true;
                return !directory && !sameOrigin(url, initial);
            }
            @Override public WebResourceResponse shouldInterceptRequest(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                if (installed && sameOrigin(uri, initial)) {
                    WebResourceResponse response = store.intercept(uri);
                    return response != null ? response : denied();
                }
                if (installed || GameStore.isLocalOrigin(uri)) return denied();
                return null;
            }
            @Override public void onReceivedError(WebView view, WebResourceRequest request, WebResourceError problem) {
                if (request.isForMainFrame()) showLoadError(request.getUrl());
            }
        });
        setContentView(web);
        if (saved == null || web.restoreState(saved) == null) web.loadUrl(initial.toString());
    }

    static boolean validNetworkUrl(Uri url) {
        if (url == null || !url.isHierarchical() || url.getUserInfo() != null || url.getHost() == null
                || GameStore.isLocalOrigin(url)) return false;
        String scheme = url.getScheme();
        if ("https".equalsIgnoreCase(scheme)) return true;
        if (!"http".equalsIgnoreCase(scheme)) return false;
        String host = url.getHost().toLowerCase(Locale.ROOT);
        if (host.equals("localhost") || host.equals("127.0.0.1") || host.equals("[::1]") || host.equals("::1")
                || host.endsWith(".local")) return true;
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) return false;
        int[] ip = new int[4];
        try {
            for (int i = 0; i < ip.length; i++) {
                if (!parts[i].matches("[0-9]{1,3}")) return false;
                ip[i] = Integer.parseInt(parts[i]);
                if (ip[i] > 255) return false;
            }
        } catch (NumberFormatException invalid) { return false; }
        return ip[0] == 10 || (ip[0] == 192 && ip[1] == 168)
                || (ip[0] == 172 && ip[1] >= 16 && ip[1] <= 31)
                || (ip[0] == 169 && ip[1] == 254);
    }

    private static boolean sameOrigin(Uri a, Uri b) {
        return a.getScheme() != null && a.getScheme().equalsIgnoreCase(b.getScheme())
                && a.getHost() != null && a.getHost().equalsIgnoreCase(b.getHost())
                && a.getPort() == b.getPort() && a.getUserInfo() == null;
    }

    private static WebResourceResponse denied() {
        return new WebResourceResponse("text/plain", "UTF-8", 403, "Forbidden", null,
                new ByteArrayInputStream(new byte[0]));
    }

    private void showLoadError(Uri failed) {
        if (isFinishing() || errorVisible) return;
        errorVisible = true;
        AlertDialog dialog = new AlertDialog.Builder(this)
                .setTitle(directory ? "Lobby directory unavailable" : "Game connection interrupted")
                .setMessage(installed ? "Reinstall this game from the library if retrying does not open it."
                        : "Check the host is still running and that this phone can reach its network.")
                .setPositiveButton("Retry", (d, w) -> {
                    if (installed ? sameOrigin(failed, initial) : validNetworkUrl(failed)) {
                        web.loadUrl(failed.toString());
                    } else web.loadUrl(initial.toString());
                })
                .setNegativeButton("Return to launcher", (d, w) -> finish()).create();
        dialog.setOnDismissListener(d -> errorVisible = false);
        dialog.show();
    }

    private void immersive() {
        getWindow().getDecorView().setSystemUiVisibility(View.SYSTEM_UI_FLAG_FULLSCREEN
                | View.SYSTEM_UI_FLAG_HIDE_NAVIGATION | View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY
                | View.SYSTEM_UI_FLAG_LAYOUT_STABLE | View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION
                | View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN);
    }
    @Override public void onWindowFocusChanged(boolean focus) {
        super.onWindowFocusChanged(focus);
        if (focus && !directory) immersive();
    }
    @Override protected void onSaveInstanceState(Bundle out) {
        super.onSaveInstanceState(out);
        if (web != null) web.saveState(out);
    }
    @Override protected void onPause() {
        if (web != null) web.onPause();
        super.onPause();
    }
    @Override protected void onResume() {
        super.onResume();
        if (web != null) web.onResume();
    }
    @Override public void onBackPressed() {
        if (directory && web != null && web.canGoBack()) web.goBack();
        else super.onBackPressed();
    }
    @Override protected void onDestroy() {
        if (web != null) {
            ((android.view.ViewGroup) web.getParent()).removeView(web);
            web.destroy();
            web = null;
        }
        super.onDestroy();
    }
}
