package com.catnmice.nflradio;

import android.app.Activity;
import android.content.*;
import android.os.*;
import android.view.*;
import android.widget.FrameLayout;

public final class MainActivity extends Activity implements ServiceConnection {
    private FrameLayout frame;
    private RadioService service;
    private boolean bound;

    @Override public void onCreate(Bundle state) {
        super.onCreate(state);
        frame = new FrameLayout(this);
        frame.setBackgroundColor(0xff08111e);
        frame.setFitsSystemWindows(true);
        setContentView(frame);
        bound = bindService(new Intent(this, RadioService.class), this, BIND_AUTO_CREATE);
    }

    @Override public void onServiceConnected(ComponentName name, IBinder binder) {
        service = ((RadioService.LocalBinder)binder).get();
        service.attach(this, frame);
    }

    @Override public void onServiceDisconnected(ComponentName name) {
        service = null;
        frame.removeAllViews();
    }

    @Override public void onBackPressed() {
        if (service == null) super.onBackPressed();
        else service.back();
    }

    @Override public void onRequestPermissionsResult(int code, String[] permissions, int[] grants) {
        super.onRequestPermissionsResult(code, permissions, grants);
        if (service != null && code == 8) service.permissionResult();
    }

    @Override public void onDestroy() {
        if (service != null) service.detach(this);
        if (bound) unbindService(this);
        super.onDestroy();
    }
}
