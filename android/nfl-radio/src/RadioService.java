package com.catnmice.nflradio;

import android.app.*;
import android.content.*;
import android.media.*;
import android.media.session.*;
import android.net.Uri;
import android.os.*;
import android.speech.*;
import android.speech.tts.*;
import android.view.*;
import android.webkit.*;
import android.widget.FrameLayout;
import org.json.*;
import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.HttpsURLConnection;

public final class RadioService extends Service {
    private static final String CHANNEL = "radio", STOP = "com.catnmice.nflradio.STOP";
    private final Handler main = new Handler(Looper.getMainLooper());
    private final ExecutorService network = Executors.newFixedThreadPool(6);
    private final AudioAttributes attributes = new AudioAttributes.Builder()
        .setUsage(AudioAttributes.USAGE_MEDIA).setContentType(AudioAttributes.CONTENT_TYPE_SPEECH).build();
    private final Map<String,Voice> voices = new HashMap<>();
    private volatile String voiceList = "[]";
    private WebView page;
    private MutableContextWrapper context;
    private MainActivity activity;
    private MediaSession session;
    private PowerManager.WakeLock wake;
    private AudioManager audio;
    private AudioFocusRequest focus;
    private TextToSpeech tts;
    private boolean ready,failed,active,focused,dead;
    private Runnable waiting;
    private String playing = "";
    private MediaPlayer player;
    private int stream,request;
    private SpeechRecognizer recognizer;
    private long generation;
    private final Runnable sessionLimit=this::stopPlayback;
    public final class LocalBinder extends Binder { RadioService get(){return RadioService.this;} }
    @Override public IBinder onBind(Intent intent) { return new LocalBinder(); }

    @Override public void onCreate(){
        super.onCreate();
        getSystemService(NotificationManager.class).createNotificationChannel(
            new NotificationChannel(CHANNEL,"Radio playback",NotificationManager.IMPORTANCE_LOW));
        audio = getSystemService(AudioManager.class);
        focus = new AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN)
            .setAudioAttributes(attributes).setWillPauseWhenDucked(true)
            .setOnAudioFocusChangeListener(change -> {if(change<0 && focused) stopPlayback();},main).build();
        wake = getSystemService(PowerManager.class).newWakeLock(PowerManager.PARTIAL_WAKE_LOCK,"NFLRadio:Listening");
        wake.setReferenceCounted(false);
        session = new MediaSession(this,"NFL Radio");
        session.setCallback(new MediaSession.Callback(){
            @Override public void onPause(){stopPlayback();}
            @Override public void onStop(){stopPlayback();}
        });
        IntentFilter noisy = new IntentFilter(AudioManager.ACTION_AUDIO_BECOMING_NOISY);
        if(Build.VERSION.SDK_INT>=33) registerReceiver(unplug,noisy,RECEIVER_NOT_EXPORTED);
        else registerReceiver(unplug,noisy);
        tts = new TextToSpeech(this,status -> main.post(()->initVoice(status)));
        main.post(tick);
    }
    private final BroadcastReceiver unplug = new BroadcastReceiver(){
        @Override public void onReceive(Context c,Intent i){if(active)stopPlayback();}
    };
    private final Runnable tick = new Runnable(){
        public void run(){
            if(dead)return;
            if(active || (activity!=null&&page.isShown())) send("tick",0,"");
            main.postDelayed(this,5000);
        }
    };
    void attach(MainActivity owner,FrameLayout frame){
        activity = owner;
        if(page==null){
            context = new MutableContextWrapper(owner);
            page = new WebView(context);
            page.setBackgroundColor(0xff08111e);
            WebSettings s = page.getSettings();
            s.setJavaScriptEnabled(true);
            s.setDomStorageEnabled(true);
            s.setAllowFileAccess(false);
            s.setAllowContentAccess(false);
            s.setMixedContentMode(WebSettings.MIXED_CONTENT_NEVER_ALLOW);
            page.setWebViewClient(new RadioPage(this){
                @Override public void onPageStarted(WebView v,String url,android.graphics.Bitmap icon){
                    generation++;
                    cancelVoice();releasePlayer();endMic();setRunning(false);
                }
            });
            page.addJavascriptInterface(new Device(),"CatnmiceAndroid");
            page.loadUrl(RadioPage.PAGE);
        }
        context.setBaseContext(owner);
        if(page.getParent()!=null)((ViewGroup)page.getParent()).removeView(page);
        frame.addView(page,new FrameLayout.LayoutParams(-1,-1));
    }
    void detach(MainActivity owner){
        if(owner!=activity)return;
        endMic();
        if(page.getParent()!=null)((ViewGroup)page.getParent()).removeView(page);
        context.setBaseContext(this);activity=null;
    }
    void back(){
        page.evaluateJavascript("(function(){const d=document.querySelector('dialog[open]');if(d){d.close();return true;}return false;})()",
            value->{if(activity!=null&&!"true".equals(value))activity.moveTaskToBack(true);});
    }
    private void send(String type,int id,String data){
        if(page!=null&&!dead)page.evaluateJavascript("window.RadioDevice?.receive("+JSONObject.quote(type)+","+id+","+
            JSONObject.quote(data).replace("\u2028","\\u2028").replace("\u2029","\\u2029")+")",null);
    }
    @Override public int onStartCommand(Intent intent,int flags,int startId){
        if(intent!=null&&STOP.equals(intent.getAction()))stopPlayback();
        return START_NOT_STICKY;
    }
    private void stopPlayback(){
        cancelVoice();releasePlayer();endMic();
        send("device-stop",0,"");setRunning(false);
    }
    private void setRunning(boolean enabled){
        if(active==enabled||dead)return;
        active=enabled;
        if(enabled){
            PendingIntent open=PendingIntent.getActivity(this,0,new Intent(this,MainActivity.class),PendingIntent.FLAG_IMMUTABLE);
            PendingIntent stop=PendingIntent.getService(this,1,new Intent(this,RadioService.class).setAction(STOP),PendingIntent.FLAG_IMMUTABLE);
            session.setSessionActivity(open);
            session.setPlaybackState(new PlaybackState.Builder()
                .setActions(PlaybackState.ACTION_STOP|PlaybackState.ACTION_PAUSE)
                .setState(PlaybackState.STATE_PLAYING,PlaybackState.PLAYBACK_POSITION_UNKNOWN,1).build());
            session.setMetadata(new MediaMetadata.Builder().putString(MediaMetadata.METADATA_KEY_TITLE,"NFL Radio")
                .putString(MediaMetadata.METADATA_KEY_ARTIST,"Radio Dial · Live audio").build());
            session.setActive(true);
            Notification notification=new Notification.Builder(this,CHANNEL)
                .setSmallIcon(android.R.drawable.ic_media_play).setContentTitle("NFL Radio")
                .setContentText("Listening for live updates").setContentIntent(open).setOngoing(true)
                .addAction(new Notification.Action.Builder(android.R.drawable.ic_media_pause,"Stop",stop).build())
                .setStyle(new Notification.MediaStyle().setMediaSession(session.getSessionToken()).setShowActionsInCompactView(0)).build();
            try{
                startService(new Intent(this,RadioService.class));
                startForeground(19,notification);
                // Do not leave a forgotten session holding a CPU lock indefinitely.
                long limit=TimeUnit.HOURS.toMillis(12);
                wake.acquire(limit);
                main.postDelayed(sessionLimit,limit);
            }catch(RuntimeException unavailable){stopPlayback();return;}
            if(!takeFocus())stopPlayback();
        }else{
            main.removeCallbacks(sessionLimit);
            if(wake.isHeld())wake.release();
            session.setActive(false);
            abandonFocus();
            stopForeground(STOP_FOREGROUND_REMOVE);stopSelf();
        }
    }
    private boolean takeFocus(){
        if(!focused)focused=audio.requestAudioFocus(focus)==AudioManager.AUDIOFOCUS_REQUEST_GRANTED;
        return focused;
    }
    private void abandonFocus(){
        if(focused){focused=false;audio.abandonAudioFocusRequest(focus);}
    }
    private void initVoice(int status){
        if(dead)return;
        failed=status!=TextToSpeech.SUCCESS;
        if(!failed){
            tts.setAudioAttributes(attributes);
            tts.setLanguage(Locale.US);
            tts.setOnUtteranceProgressListener(new UtteranceProgressListener(){
                public void onStart(String id){voiceEvent(id,"start");}
                public void onDone(String id){voiceEvent(id,"end");}
                public void onError(String id){voiceEvent(id,"error");}
                public void onStop(String id,boolean interrupted){voiceEvent(id,"error");}
            });
            JSONArray list=new JSONArray();
            Set<Voice> installed=tts.getVoices();
            if(installed!=null)for(Voice v:installed){
                if(!"en".equals(v.getLocale().getLanguage())||v.getFeatures().contains(TextToSpeech.Engine.KEY_FEATURE_NOT_INSTALLED))continue;
                voices.put(v.getName(),v);
                try{
                    list.put(new JSONObject().put("voiceURI",v.getName()).put("lang",v.getLocale().toLanguageTag())
                        .put("localService",!v.isNetworkConnectionRequired())
                        .put("name",v.getName()+(v.isNetworkConnectionRequired()?" · online":" · device")));
                }catch(JSONException ignored){}
            }
            voiceList=list.toString();ready=true;send("voiceschanged",0,"");
        }
        if(waiting!=null){Runnable action=waiting;waiting=null;action.run();}
    }
    private void voiceEvent(String id,String event){
        main.post(()->{
            if(!playing.equals(id))return;
            if(!event.equals("start")){playing="";if(!active)abandonFocus();}
            send("voice",Integer.parseInt(id),event);
        });
    }
    private void cancelVoice(){
        waiting=null;playing="";
        if(ready)tts.stop();
        if(!active)abandonFocus();
    }
    private void speakText(int id,String text,String name,float speed,float pitch,float volume){
        if(!ready&&!failed){waiting=()->speakText(id,text,name,speed,pitch,volume);return;}
        if(!ready||!takeFocus()){send("voice",id,"error");return;}
        Voice v=voices.get(name);
        if(v==null||tts.setVoice(v)==TextToSpeech.ERROR){
            Voice fallback=tts.getDefaultVoice();
            if(fallback==null||!"en".equals(fallback.getLocale().getLanguage())||tts.setVoice(fallback)==TextToSpeech.ERROR)
                tts.setLanguage(Locale.US);
        }
        tts.setSpeechRate(speed);tts.setPitch(pitch);
        Bundle params=new Bundle();
        params.putFloat(TextToSpeech.Engine.KEY_PARAM_VOLUME,volume);
        playing=Integer.toString(id);
        if(tts.speak(text,TextToSpeech.QUEUE_FLUSH,params,playing)==TextToSpeech.ERROR)voiceEvent(playing,"error");
    }
    private void releasePlayer(){
        if(player!=null){player.release();player=null;}
        stream=0;
    }
    private void startStation(int id,String url,float level){
        if(!"https".equals(Uri.parse(url).getScheme())||!active){send("station",id,"error");return;}
        try{
            if(player!=null&&stream==id){player.start();send("station",id,"playing");return;}
            releasePlayer();stream=id;
            player=new MediaPlayer();
            player.setAudioAttributes(attributes);player.setVolume(level,level);
            player.setOnPreparedListener(p->{if(p==player){p.start();send("station",id,"playing");}});
            player.setOnCompletionListener(p->{if(p==player)send("station",id,"ended");});
            player.setOnErrorListener((p,what,extra)->{if(p==player){releasePlayer();send("station",id,"error");}return true;});
            player.setOnInfoListener((p,what,extra)->{
                if(p==player&&what==MediaPlayer.MEDIA_INFO_BUFFERING_START)send("station",id,"waiting");
                if(p==player&&what==MediaPlayer.MEDIA_INFO_BUFFERING_END&&p.isPlaying())send("station",id,"playing");
                return false;
            });
            player.setDataSource(url);player.prepareAsync();
        }catch(IOException|RuntimeException ex){releasePlayer();send("station",id,"error");}
    }
    private void endMic(){
        request=0;
        if(recognizer!=null){recognizer.destroy();recognizer=null;}
    }
    private void microphone(int id){
        endMic();
        if(activity==null||!SpeechRecognizer.isRecognitionAvailable(this)){send("command",id,"error");return;}
        request=id;
        if(!hasMic()){
            activity.requestPermissions(new String[]{android.Manifest.permission.RECORD_AUDIO},8);return;
        }
        permissionResult();
    }
    private boolean hasMic(){
        return checkSelfPermission(android.Manifest.permission.RECORD_AUDIO)==android.content.pm.PackageManager.PERMISSION_GRANTED;
    }
    void permissionResult(){
        int id=request;
        if(id==0)return;
        if(!hasMic()){send("command",id,"not-allowed");endMic();return;}
        recognizer=SpeechRecognizer.createSpeechRecognizer(this);
        recognizer.setRecognitionListener(new RecognitionListener(){
            public void onReadyForSpeech(Bundle b){if(id==request)send("command",id,"start");}
            public void onBeginningOfSpeech(){}
            public void onRmsChanged(float f){}
            public void onBufferReceived(byte[] b){}
            public void onEndOfSpeech(){}
            public void onPartialResults(Bundle b){}
            public void onEvent(int type,Bundle b){}
            public void onError(int code){if(id==request){send("command",id,"error");endMic();}}
            public void onResults(Bundle b){
                if(id!=request)return;
                List<String> words=b.getStringArrayList(SpeechRecognizer.RESULTS_RECOGNITION);
                send("command",id,words==null||words.isEmpty()?"error":"="+words.get(0));endMic();
            }
        });
        recognizer.startListening(new Intent(RecognizerIntent.ACTION_RECOGNIZE_SPEECH)
            .putExtra(RecognizerIntent.EXTRA_LANGUAGE_MODEL,RecognizerIntent.LANGUAGE_MODEL_FREE_FORM)
            .putExtra(RecognizerIntent.EXTRA_LANGUAGE,"en-US"));
    }
    private static String fetch(String url) throws IOException {
        if(!url.matches("https://site\\.api\\.espn\\.com/apis/site/v2/sports/football/(nfl|college-football)/(scoreboard(\\?groups=80&limit=1000)?|summary\\?event=[0-9]+|teams/[0-9]+/roster)"))
            throw new IOException("Unsupported feed");
        HttpsURLConnection c=(HttpsURLConnection)new URL(url).openConnection();
        c.setConnectTimeout(4500);c.setReadTimeout(6500);c.setUseCaches(false);
        c.setInstanceFollowRedirects(false);
        c.setRequestProperty("Accept","application/json");
        try{
            if(c.getResponseCode()!=200)throw new IOException("Feed unavailable");
            try(InputStream in=c.getInputStream();ByteArrayOutputStream bytes=new ByteArrayOutputStream()){
                byte[] chunk=new byte[16384];
                for(int n;(n=in.read(chunk))!=-1;){
                    if(bytes.size()+n>12*1024*1024)throw new IOException("Oversized response");
                    bytes.write(chunk,0,n);
                }
                return bytes.toString("UTF-8");
            }
        }finally{c.disconnect();}
    }
    public final class Device {
        // Interface methods run on WebView's bridge thread. Serialize player,
        // session, and speech state on the main looper.
        @JavascriptInterface public String voices(){return voiceList;}
        @JavascriptInterface public void playback(boolean radio,boolean calls){main.post(()->setRunning(radio||calls));}
        @JavascriptInterface public void speak(int id,String text,String voice,float rate,float pitch,float volume){
            main.post(()->speakText(id,text,voice,rate,pitch,volume));
        }
        @JavascriptInterface public void cancelSpeech(){main.post(RadioService.this::cancelVoice);}
        @JavascriptInterface public void play(int id,String url,float level){main.post(()->startStation(id,url,level));}
        @JavascriptInterface public void volume(int id,float level){main.post(()->{if(stream==id&&player!=null)player.setVolume(level,level);});}
        @JavascriptInterface public void pause(int id){main.post(()->{
            if(stream==id&&player!=null){
                try{if(player.isPlaying())player.pause();else releasePlayer();}
                catch(IllegalStateException ignored){releasePlayer();}
            }
        });}
        @JavascriptInterface public void release(int id){main.post(()->{if(stream==id)releasePlayer();});}
        @JavascriptInterface public void listen(int id){main.post(()->microphone(id));}
        @JavascriptInterface public void endListening(int id,boolean cancel){main.post(()->{
            if(request!=id)return;
            if(cancel||recognizer==null){endMic();if(!cancel)send("command",id,"not-allowed");}
            else recognizer.stopListening();
        });}
        @JavascriptInterface public void fetchGame(int id,String url){
            main.post(()->{
                if(dead)return;
                long from=generation;
                network.execute(()->{
                    String result;
                    try{result=fetch(url);}catch(IOException unavailable){result="";}
                    final String response=result;
                    main.post(()->{if(generation==from)send("data",id,response);});
                });
            });
        }
    }
    @Override public void onDestroy(){
        setRunning(false);dead=true;
        unregisterReceiver(unplug);main.removeCallbacksAndMessages(null);network.shutdownNow();
        releasePlayer();cancelVoice();endMic();session.release();tts.shutdown();
        if(page!=null){page.removeJavascriptInterface("CatnmiceAndroid");page.destroy();}
        super.onDestroy();
    }
}
