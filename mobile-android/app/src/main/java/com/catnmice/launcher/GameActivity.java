package com.catnmice.launcher;

import android.app.Activity;
import android.app.AlertDialog;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ApplicationInfo;
import android.graphics.Color;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.Message;
import android.view.View;
import android.view.WindowInsets;
import android.view.WindowInsetsController;
import android.view.WindowManager;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceError;
import android.webkit.WebResourceRequest;
import android.webkit.WebResourceResponse;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.Locale;

/** Native storage is exposed only as read-only files on the installed game's HTTPS origin. */
public final class GameActivity extends Activity {
    private GameStore store;
    private Uri initial;
    private boolean installed;
    private boolean directory;
    private WebView web;
    private boolean errorVisible;
    private FrameLayout stage;
    private View fullscreenView;
    private WebChromeClient.CustomViewCallback fullscreenCallback;
    private final ArrayList<WebView> windows = new ArrayList<>();
    private android.window.OnBackInvokedCallback systemBack;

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
        stage = new FrameLayout(this);
        stage.setBackgroundColor(Color.BLACK);
        setContentView(stage);
        immersive();
        boolean debug = (getApplicationInfo().flags & ApplicationInfo.FLAG_DEBUGGABLE) != 0;
        WebView.setWebContentsDebuggingEnabled(debug);
        web = addWindow();
        if (saved == null || web.restoreState(saved) == null) web.loadUrl(initial.toString());
        if (saved != null) {
            ArrayList<Bundle> popups = saved.getParcelableArrayList("popupStates");
            if (popups != null) for (Bundle state : popups) addWindow().restoreState(state);
        }
        if (Build.VERSION.SDK_INT >= 33) {
            systemBack = this::goBack;
            getOnBackInvokedDispatcher().registerOnBackInvokedCallback(
                    android.window.OnBackInvokedDispatcher.PRIORITY_DEFAULT, systemBack);
        }
    }

    private WebView addWindow() {
        if (!windows.isEmpty()) activeWindow().setVisibility(View.INVISIBLE);
        WebView player = new WebView(this);
        player.setBackgroundColor(Color.rgb(14, 21, 33));
        WebSettings settings = player.getSettings();
        settings.setJavaScriptEnabled(true);
        settings.setDomStorageEnabled(true);
        settings.setAllowFileAccess(false);
        settings.setAllowContentAccess(false);
        settings.setAllowFileAccessFromFileURLs(false);
        settings.setAllowUniversalAccessFromFileURLs(false);
        settings.setMixedContentMode(WebSettings.MIXED_CONTENT_NEVER_ALLOW);
        settings.setSupportMultipleWindows(true);
        settings.setJavaScriptCanOpenWindowsAutomatically(directory);
        settings.setUseWideViewPort(true);
        settings.setLoadWithOverviewMode(true);
        settings.setMediaPlaybackRequiresUserGesture(true);
        player.setWebChromeClient(new WebChromeClient() {
            @Override public boolean onCreateWindow(WebView opener, boolean dialog, boolean gesture, Message result) {
                if ((!gesture && !directory) || windows.size() >= 4 || opener != activeWindow()) return false;
                dismissFullscreen();
                WebView popup = addWindow();
                WebView.WebViewTransport transport = (WebView.WebViewTransport) result.obj;
                transport.setWebView(popup);
                result.sendToTarget();
                return true;
            }
            @Override public void onCloseWindow(WebView view) {
                if (view != web && view == activeWindow()) closePopup();
            }
            @Override public void onShowCustomView(View custom, CustomViewCallback callback) {
                if (fullscreenView != null || player != activeWindow()) {
                    callback.onCustomViewHidden();
                    return;
                }
                fullscreenView = custom;
                fullscreenCallback = callback;
                player.setVisibility(View.INVISIBLE);
                stage.addView(custom, new FrameLayout.LayoutParams(-1, -1));
                immersive();
            }
            @Override public void onHideCustomView() { dismissFullscreen(); }
        });
        player.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri url = request.getUrl();
                if ("about:blank".equals(url.toString())) return false;
                if (installed && request.isForMainFrame() && isCatnMiceLobby(url)) {
                    // The offline game keeps its isolated origin. Open its multiplayer directory
                    // in a network player, with Android Back returning to this game.
                    if (view != web && view == activeWindow()) view.post(() -> {
                        if (view == activeWindow()) closePopup();
                    });
                    openNetwork(GameActivity.this, url.toString(), true);
                    return true;
                }
                return installed ? !sameOrigin(url, initial) : !validNetworkUrl(url);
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
            @Override public void onPageFinished(WebView view, String address) {
                // The hub dynamically renders its Library tab and preserves its menu selection.
                // Select it only for the explicit native catalog link, once per loaded document.
                Uri uri = Uri.parse(address);
                if (!installed && isCatnMiceLobby(uri) && "game-library".equals(uri.getFragment())) {
                    view.evaluateJavascript("(function(){if(window.__catnCatalog)return;window.__catnCatalog=true;"
                            + "let n=0;function select(){if(location.hash!=='#game-library')return;"
                            + "const panel=document.getElementById('view-singleplayer');"
                            + "if(panel&&panel.classList.contains('active'))return;"
                            + "const tab=document.querySelector('[data-view=singleplayer]');if(tab)tab.click();"
                            + "if(++n<48)setTimeout(select,250);}select();})()", null);
                }
            }
            @Override public void onReceivedError(WebView view, WebResourceRequest request, WebResourceError problem) {
                if (request.isForMainFrame() && view == activeWindow()) showLoadError(request.getUrl());
            }
        });
        windows.add(player);
        stage.addView(player, new FrameLayout.LayoutParams(-1, -1));
        return player;
    }

    private WebView activeWindow() {
        return windows.isEmpty() ? null : windows.get(windows.size() - 1);
    }
    private void closePopup() {
        if (windows.size() < 2) return;
        dismissFullscreen();
        WebView removed = windows.remove(windows.size() - 1);
        stage.removeView(removed);
        removed.destroy();
        activeWindow().setVisibility(View.VISIBLE);
        activeWindow().requestFocus();
        immersive();
    }
    private void dismissFullscreen() {
        if (fullscreenView == null) return;
        View previous = fullscreenView;
        WebChromeClient.CustomViewCallback callback = fullscreenCallback;
        fullscreenView = null;
        fullscreenCallback = null;
        stage.removeView(previous);
        if (activeWindow() != null) activeWindow().setVisibility(View.VISIBLE);
        if (callback != null) callback.onCustomViewHidden();
        immersive();
    }
    private static boolean isCatnMiceLobby(Uri uri) {
        return "https".equalsIgnoreCase(uri.getScheme()) && uri.getUserInfo() == null && uri.getPort() == -1
                && ("catnmice.com".equalsIgnoreCase(uri.getHost()) || "www.catnmice.com".equalsIgnoreCase(uri.getHost()))
                && "/lobby/lobby.html".equals(uri.getPath());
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
                        activeWindow().loadUrl(failed.toString());
                    } else activeWindow().loadUrl(initial.toString());
                })
                .setNegativeButton("Return to launcher", (d, w) -> finish()).create();
        dialog.setOnDismissListener(d -> errorVisible = false);
        dialog.show();
    }

    private void immersive() {
        if (Build.VERSION.SDK_INT >= 30) {
            getWindow().setDecorFitsSystemWindows(false);
            WindowInsetsController controller = getWindow().getInsetsController();
            if (controller != null) {
                controller.setSystemBarsBehavior(WindowInsetsController.BEHAVIOR_SHOW_TRANSIENT_BARS_BY_SWIPE);
                controller.hide(WindowInsets.Type.systemBars());
            }
        } else {
            getWindow().getDecorView().setSystemUiVisibility(View.SYSTEM_UI_FLAG_FULLSCREEN
                    | View.SYSTEM_UI_FLAG_HIDE_NAVIGATION | View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY
                    | View.SYSTEM_UI_FLAG_LAYOUT_STABLE | View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION
                    | View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN);
        }
        if (Build.VERSION.SDK_INT >= 28) {
            WindowManager.LayoutParams attributes = getWindow().getAttributes();
            if (attributes.layoutInDisplayCutoutMode != WindowManager.LayoutParams.LAYOUT_IN_DISPLAY_CUTOUT_MODE_SHORT_EDGES) {
                attributes.layoutInDisplayCutoutMode = WindowManager.LayoutParams.LAYOUT_IN_DISPLAY_CUTOUT_MODE_SHORT_EDGES;
                getWindow().setAttributes(attributes);
            }
        }
    }
    @Override public void onWindowFocusChanged(boolean focus) {
        super.onWindowFocusChanged(focus);
        if (focus && stage != null) immersive();
    }
    @Override protected void onSaveInstanceState(Bundle out) {
        super.onSaveInstanceState(out);
        if (web == null) return;
        web.saveState(out);
        ArrayList<Bundle> popups = new ArrayList<>();
        for (int i = 1; i < windows.size(); i++) {
            Bundle state = new Bundle();
            if (windows.get(i).saveState(state) != null) popups.add(state);
        }
        out.putParcelableArrayList("popupStates", popups);
    }
    @Override protected void onPause() {
        for (WebView view : windows) view.onPause();
        super.onPause();
    }
    @Override protected void onResume() {
        super.onResume();
        for (WebView view : windows) view.onResume();
        if (stage != null) immersive();
    }
    private void goBack() {
        if (fullscreenView != null) dismissFullscreen();
        else if (windows.size() > 1) closePopup();
        else if (!installed && web != null && web.canGoBack()) web.goBack();
        else finish();
    }
    @Override public void onBackPressed() { goBack(); }
    @Override protected void onDestroy() {
        if (Build.VERSION.SDK_INT >= 33 && systemBack != null) {
            getOnBackInvokedDispatcher().unregisterOnBackInvokedCallback(systemBack);
        }
        dismissFullscreen();
        for (WebView view : windows) {
            stage.removeView(view);
            view.destroy();
        }
        windows.clear();
        web = null;
        super.onDestroy();
    }
}
