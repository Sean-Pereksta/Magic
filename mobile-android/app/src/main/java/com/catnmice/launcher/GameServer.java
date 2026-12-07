package com.catnmice.launcher;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** A phone owns one Lantern Relay arena. The authoritative clock and seats belong to the service. */
public final class GameServer implements Closeable {
    private final SecureRandom entropy = new SecureRandom();
    private final String code = randomHex(8);
    private final String instanceToken = randomHex(24);
    private final String hostId = UUID.randomUUID().toString();
    private volatile boolean publicListing;
    private final Map<String,byte[]> files = new HashMap<>();
    private final LinkedHashMap<String,Seat> seats = new LinkedHashMap<>();
    // Chromium preconnects before it has HTTP bytes to send. Give each accepted
    // socket a reader immediately so those idle connections cannot queue a join.
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(0, 32, 15, TimeUnit.SECONDS, new SynchronousQueue<Runnable>());
    private final Set<Socket> clients = Collections.newSetFromMap(new ConcurrentHashMap<Socket,Boolean>());
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile ServerSocket listener;
    private final double[] bloomX = new double[8], bloomY = new double[8];
    private long lastTick = System.nanoTime(), roundEnd, round = 1;
    private int total, nextId = 1;
    private static final long SECOND = 1_000_000_000L;
    private static final String[][] ASSETS = {{"index.html","text/html; charset=utf-8"},{"orbit.js","text/javascript; charset=utf-8"},{"orbit.css","text/css; charset=utf-8"}};

    public GameServer(File installedDirectory) throws IOException {
        File root = installedDirectory.getCanonicalFile();
        for (String[] asset : ASSETS) {
            File file = new File(root,asset[0]).getCanonicalFile();
            if (!root.equals(file.getParentFile()) || !file.isFile() || file.length() > 2_000_000) throw new IOException("Lantern Relay pack is incomplete");
            try (InputStream in = new FileInputStream(file)) { files.put(asset[0], readAsset(in)); }
        }
        for (int i=0;i<bloomX.length;i++) spawnBloom(i);
    }
    private static byte[] readAsset(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        for (int n; (n=in.read(buffer))!=-1;) {
            if (out.size()+n>2_000_000) throw new IOException("Asset is too large");
            out.write(buffer,0,n);
        }
        return out.toByteArray();
    }
    public void start() throws IOException { start(0); }
    public synchronized void start(int port) throws IOException {
        if (listener!=null || closed.get()) throw new IOException("Room is no longer available");
        ServerSocket bound = new ServerSocket();
        try { bound.setReuseAddress(true); bound.bind(new InetSocketAddress(port)); }
        catch (IOException e) { bound.close(); throw e; }
        listener = bound;
        new Thread(() -> acceptLoop(bound),"Orbit-room-listener").start();
    }
    public int getPort() { ServerSocket s = listener; return s == null ? 0 : s.getLocalPort(); }
    public String getCode() { return code; }
    public String getInstanceToken() { return instanceToken; }
    public String getHostId() { return hostId; }
    public int getCapacity() { return 8; }
    public void setPublicListing(boolean visible) { publicListing=visible; }
    public String getJoinPath() { return "/r/"+code+"/"; }
    public synchronized int getPlayerCount() {
        pruneExpiredSeats();
        return seats.size();
    }

    private void pruneExpiredSeats() {
        long cutoff = System.nanoTime() - 1800 * SECOND;
        Iterator<Seat> it = seats.values().iterator();
        while (it.hasNext()) if (it.next().seen < cutoff) it.remove();
    }

    private void acceptLoop(ServerSocket bound) {
        while (!closed.get()) {
            try {
                Socket socket = bound.accept();
                clients.add(socket);
                if (closed.get()) { closeSocket(socket); break; }
                try { workers.execute(() -> serve(socket)); }
                catch (RejectedExecutionException e) { closeSocket(socket); }
            } catch (IOException e) { break; }
        }
    }
    private void serve(Socket socket) {
        try {
            socket.setSoTimeout(1200);
            InputStream in = new BufferedInputStream(socket.getInputStream());
            OutputStream out = new BufferedOutputStream(socket.getOutputStream());
            String line = readLine(in,1024);
            socket.setSoTimeout(4000);
            String[] request = line.split(" ",3);
            if(request.length!=3) return;
            Map<String,String> headers = new HashMap<>();
            int bytes = 0;
            for (int count=0; ;count++) {
                String h=readLine(in,2048);
                if(h.isEmpty()) break;
                bytes+=h.length();
                int pos=h.indexOf(':');
                if(pos<1 || count>=48 || bytes>8192) return;
                headers.put(h.substring(0,pos).toLowerCase(Locale.US), h.substring(pos+1).trim());
            }
            String method=request[0], path=request[1].split("\\?",2)[0];
            String prefix=getJoinPath();
            if ("GET".equals(method) && publicListing && "/__catnmice/status".equals(path)) {
                int players=getPlayerCount();
                String data="{\"game\":\"lanternrelay\",\"hostId\":\""+hostId+"\",\"name\":\"Lantern Relay · Android\",\"visibility\":\"public\",\"phase\":\"playing\",\"players\":"+players+
                    ",\"capacity\":"+getCapacity()+",\"queued\":0,\"joinable\":"+(players<getCapacity())+"}";
                reply(out,200,"application/json",data.getBytes(StandardCharsets.UTF_8),"Access-Control-Allow-Origin: *\r\n");
                return;
            }
            if ("GET".equals(method) && publicListing && "/__catnmice/join".equals(path)) {
                reply(out,302,"text/plain",new byte[0],"Location: "+prefix+"\r\n");
                return;
            }
            if (!path.startsWith(prefix)) { reply(out,404,"text/plain","Room link required"); return; }
            String route=path.substring(prefix.length());
            if ("GET".equals(method) && "probe".equals(route)) { reply(out,200,"text/plain",instanceToken); return; }
            if ("GET".equals(method)) {
                if(route.isEmpty()) route="index.html";
                for(String[] asset:ASSETS) if(asset[0].equals(route)) { reply(out,200,asset[1],files.get(route)); return; }
                if("state".equals(route)) {
                    String body;
                    synchronized(this) {
                        Seat seat=seats.get(headers.get("x-orbit-seat"));
                        body=null;
                        if(seat!=null) { seat.seen=System.nanoTime(); body=state(); }
                    }
                    if(body==null) reply(out,403,"text/plain","Seat required");
                    else reply(out,200,"application/json",body);
                    return;
                }
            }
            if ("POST".equals(method) && ("join".equals(route) || "move".equals(route))) {
                if(!"1".equals(headers.get("x-orbit-client"))) { reply(out,403,"text/plain","Game client required"); return; }
                int length;
                try { length=Integer.parseInt(headers.get("content-length")); } catch(RuntimeException e) { length=-1; }
                if(length<0 || length>256 || headers.containsKey("transfer-encoding")) { reply(out,400,"text/plain","Bad message"); return; }
                byte[] body=new byte[length];
                new DataInputStream(in).readFully(body);
                String input=new String(body,StandardCharsets.UTF_8);
                Response result="join".equals(route) ? join(input,headers.get("x-orbit-seat")) : move(input,headers.get("x-orbit-seat"));
                reply(out,result.status,result.status==200 ? "application/json" : "text/plain",result.text);
                return;
            }
            reply(out,404,"text/plain","Unknown route");
        } catch (IOException ignored) { /* A sleeping client can close a pending poll. */ }
        finally { closeSocket(socket); }
    }
    private static String readLine(InputStream in,int limit) throws IOException {
        StringBuilder text=new StringBuilder();
        while(text.length()<limit){
            int ch=in.read();
            if(ch<0) throw new EOFException();
            if(ch=='\n') return text.toString();
            if(ch!='\r') text.append((char)ch);
        }
        throw new IOException("Header too long");
    }
    private static void reply(OutputStream out,int status,String type,String data) throws IOException {
        reply(out,status,type,data.getBytes(StandardCharsets.UTF_8));
    }
    private static void reply(OutputStream out,int status,String type,byte[] data) throws IOException {
        reply(out,status,type,data,"");
    }
    private static void reply(OutputStream out,int status,String type,byte[] data,String extra) throws IOException {
        String reason=status==200?"OK":status==302?"Found":status==403?"Forbidden":status==404?"Not Found":status==409?"Conflict":"Bad Request";
        String headers="HTTP/1.1 "+status+" "+reason+"\r\nContent-Type: "+type+"\r\nContent-Length: "+data.length+
            "\r\n"+extra+"Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n"+
            "Content-Security-Policy: default-src 'self'; style-src 'self'; script-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'\r\nConnection: close\r\n\r\n";
        out.write(headers.getBytes(StandardCharsets.US_ASCII)); out.write(data); out.flush();
    }
    private static final class Response {
        final int status; final String text;
        Response(int status,String text){this.status=status;this.text=text;}
    }
    private static final class Seat {
        int id, score; String name; double x,y,targetX,targetY; long seen;
    }
    private synchronized Response join(String name,String token) {
        pruneExpiredSeats();
        tick();
        Seat seat=seats.get(token);
        if(seat==null) {
            if(seats.size()>=getCapacity()) return new Response(409,"Room is full");
            seat=new Seat(); seat.id=nextId++; seat.name=name.replaceAll("[^a-zA-Z0-9 _-]","").trim();
            if(seat.name.isEmpty()) seat.name="Pilot "+seat.id;
            if(seat.name.length()>16) seat.name=seat.name.substring(0,16);
            double angle=seat.id*2.4;
            seat.x=seat.targetX=500+Math.cos(angle)*150; seat.y=seat.targetY=300+Math.sin(angle)*110;
            token=randomHex(24); seats.put(token,seat);
            if(roundEnd==0) roundEnd=System.nanoTime()+90*SECOND;
        }
        seat.seen=System.nanoTime();
        return new Response(200,"{\"id\":"+seat.id+",\"token\":\""+token+"\"}");
    }
    private synchronized Response move(String input,String token) {
        Seat seat=seats.get(token);
        if(seat==null) return new Response(403,"Seat required");
        String[] args=input.split(",",-1);
        if(args.length!=2) return new Response(400,"Expected coordinates");
        try {
            int x=Integer.parseInt(args[0]), y=Integer.parseInt(args[1]); tick();
            seat.targetX=Math.max(15,Math.min(985,x)); seat.targetY=Math.max(15,Math.min(585,y));
            seat.seen=System.nanoTime(); return new Response(200,"{}");
        } catch(NumberFormatException e) { return new Response(400,"Invalid coordinates"); }
    }
    private void tick() {
        long now=System.nanoTime();
        double elapsed=Math.min(8.0,(now-lastTick)/(double)SECOND); lastTick=now;
        if(roundEnd!=0 && now>=roundEnd) {
            round++; total=0; roundEnd=now+90*SECOND;
            for(Seat s:seats.values()) s.score=0;
            for(int i=0;i<bloomX.length;i++) spawnBloom(i);
        }
        // Short steps let an input cross a bloom between two network polls.
        while(elapsed>0) {
            double delta=Math.min(elapsed,0.08); elapsed-=delta;
            for(Seat s:seats.values()) {
                double dx=s.targetX-s.x, dy=s.targetY-s.y, distance=Math.hypot(dx,dy);
                if(distance>0.1) {
                    double move=Math.min(distance,240*delta); s.x+=move*dx/distance; s.y+=move*dy/distance;
                }
                for(int i=0;i<bloomX.length;i++) if(Math.hypot(s.x-bloomX[i],s.y-bloomY[i])<24) {
                    s.score++; total++; spawnBloom(i);
                }
            }
        }
    }
    private void spawnBloom(int i) { bloomX[i]=35+entropy.nextInt(930); bloomY[i]=35+entropy.nextInt(530); }
    private synchronized String state() {
        tick();
        StringBuilder b=new StringBuilder(800);
        b.append("{\"round\":").append(round).append(",\"left\":").append(Math.max(0,(roundEnd-System.nanoTime()+SECOND-1)/SECOND))
            .append(",\"score\":").append(total).append(",\"players\":[");
        boolean comma=false;
        for(Seat s:seats.values()) {
            if(comma)b.append(','); comma=true;
            b.append("{\"id\":").append(s.id).append(",\"name\":\"").append(s.name).append("\",\"x\":").append(Math.round(s.x))
                .append(",\"y\":").append(Math.round(s.y)).append(",\"score\":").append(s.score).append('}');
        }
        b.append("],\"blooms\":[");
        for(int i=0;i<bloomX.length;i++) {if(i>0)b.append(',');b.append('[').append((int)bloomX[i]).append(',').append((int)bloomY[i]).append(']');}
        return b.append("]}").toString();
    }
    private String randomHex(int bytes) {
        byte[] random=new byte[bytes]; entropy.nextBytes(random);
        char[] output=new char[bytes*2]; String digits="0123456789abcdef";
        for(int i=0;i<bytes;i++){output[2*i]=digits.charAt((random[i]&255)>>>4);output[2*i+1]=digits.charAt(random[i]&15);}
        return new String(output);
    }
    private void closeSocket(Socket s) { clients.remove(s);try{s.close();}catch(IOException ignored){} }
    @Override public synchronized void close() {
        if(!closed.compareAndSet(false,true)) return;
        ServerSocket s=listener; if(s!=null) try{s.close();}catch(IOException ignored){}
        for(Socket client:clients) closeSocket(client);
        workers.shutdownNow(); seats.clear();
    }
}
