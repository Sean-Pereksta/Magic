package com.catnmice.nflradio;

import android.content.*;
import android.net.Uri;
import android.webkit.*;
import java.io.*;
import java.util.*;

// Serve only APK assets on a private HTTPS origin. No remote document, frame
// or script gets access to the annotated device interface.
class RadioPage extends WebViewClient {
    static final String ORIGIN = "https://appassets.androidplatform.net";
    static final String PAGE = ORIGIN + "/game/nfl-radio.html";
    private final Context context;
    RadioPage(Context context) { this.context = context; }

    @Override public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest req) {
        Uri uri = req.getUrl();
        if (!req.isForMainFrame()) return true;
        String url = uri.toString();
        if (url.equals(PAGE) || url.matches(PAGE.replace(".", "\\.") + "\\?league=(nfl|college)")) return false;
        if (!"https".equals(uri.getScheme())) return true;
        if (url.startsWith(ORIGIN + "/")) uri = Uri.parse("https://www.catnmice.com/");
        try {
            context.startActivity(new Intent(Intent.ACTION_VIEW, uri).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK));
        } catch (ActivityNotFoundException ignored) {}
        return true;
    }

    @Override public WebResourceResponse shouldInterceptRequest(WebView view, WebResourceRequest req) {
        Uri uri = req.getUrl();
        String path = uri.getPath();
        if (!uri.toString().startsWith(ORIGIN + "/")) return req.isForMainFrame() ? missing() : null;
        if (path == null || path.contains("..") ||
            !(path.equals("/game/nfl-radio.html") || path.startsWith("/game/nfl-radio/"))) return missing();
        String type = path.endsWith(".html") ? "text/html" : path.endsWith(".css") ? "text/css" :
            path.endsWith(".js") || path.endsWith(".mjs") ? "text/javascript" :
            path.endsWith(".wasm") ? "application/wasm" : path.endsWith(".json") ? "application/json" : "application/octet-stream";
        try {
            InputStream in = context.getAssets().open(path.substring(1));
            Map<String,String> headers = new HashMap<>();
            headers.put("Cache-Control", "no-store");
            if (type.equals("text/html")) headers.put("Content-Security-Policy",
                "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; worker-src 'self'; " +
                "connect-src 'self' https:; img-src 'self' https: data:; style-src 'self' 'unsafe-inline'; " +
                "frame-src 'none'; base-uri 'none'; form-action 'none'");
            return new WebResourceResponse(type, type.startsWith("text/") ? "UTF-8" : null, 200, "OK", headers, in);
        } catch (IOException missing) { return missing(); }
    }

    private WebResourceResponse missing() {
        return new WebResourceResponse("text/plain","UTF-8",404,"Not found",
            Collections.emptyMap(),new ByteArrayInputStream(new byte[0]));
    }
}
