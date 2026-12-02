import com.catnmice.launcher.GameServer;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.regex.*;

/** Two independent HTTP clients exercise the same API as the mobile game. */
public final class HostTest {
    static final class Reply {
        int status; String body,location,cors;
        Reply(int status,String body,String location,String cors){this.status=status;this.body=body;this.location=location;this.cors=cors;}
    }
    static Reply request(String url,String data,String token) throws IOException {
        HttpURLConnection c=(HttpURLConnection)new URL(url).openConnection();
        c.setInstanceFollowRedirects(false);c.setConnectTimeout(2000);c.setReadTimeout(3000);
        if(token!=null) c.setRequestProperty("X-Orbit-Seat",token);
        if(data!=null) {
            byte[] bytes=data.getBytes(StandardCharsets.UTF_8);
            c.setRequestMethod("POST");c.setDoOutput(true);c.setFixedLengthStreamingMode(bytes.length);
            c.setRequestProperty("X-Orbit-Client","1");
            try(OutputStream out=c.getOutputStream()){out.write(bytes);}
        }
        try {
            int status=c.getResponseCode();
            InputStream source=status>=400?c.getErrorStream():c.getInputStream();
            ByteArrayOutputStream result=new ByteArrayOutputStream();
            if(source!=null) try(InputStream in=source){byte[] buf=new byte[1024];for(int n;(n=in.read(buf))!=-1;) result.write(buf,0,n);}
            return new Reply(status,result.toString("UTF-8"),c.getHeaderField("Location"),c.getHeaderField("Access-Control-Allow-Origin"));
        } finally {c.disconnect();}
    }
    static void check(boolean test,String message){if(!test) throw new AssertionError(message);}
    static String token(Reply r) {
        Matcher m=Pattern.compile("\"token\":\"([a-f0-9]{48})\"").matcher(r.body);
        check(r.status==200 && m.find(),"Join must issue private seat"); return m.group(1);
    }
    static int coord(Reply r,String name,String axis){
        Matcher m=Pattern.compile("\"name\":\""+name+"\"[^}]*?\""+axis+"\":([0-9]+)").matcher(r.body);
        check(r.status==200 && m.find(),"Missing "+axis+" for "+name);return Integer.parseInt(m.group(1));
    }
    public static void main(String[] args) throws Exception {
        if(args.length!=1)throw new IllegalArgumentException("Pass the host-game asset directory");
        File assets=new File(args[0]); String origin,room;
        try(GameServer server=new GameServer(assets)) {
            server.start();origin="http://127.0.0.1:"+server.getPort();room=origin+server.getJoinPath();
            try(GameServer collision=new GameServer(assets)) {
                boolean busy=false;try{collision.start(server.getPort());}catch(IOException expected){busy=true;}check(busy,"Busy port should fail");
            }
            check(request(room,null,null).body.contains("Lantern Relay"),"Game page");
            check(request(room+"orbit.js",null,null).status==200,"Game controls");
            check(request(room+"probe",null,null).body.equals(server.getInstanceToken()),"Tunnel instance proof");
            check(request(origin+"/__catnmice/status",null,null).status==404,"Private lobby status is hidden");
            check(request(origin+"/__catnmice/join",null,null).status==404,"Private room code is hidden");
            check(request(room+"%2e%2e%2findex.html",null,null).status==404,"Only approved assets");
            String host,guest;
            List<Socket> preconnects = new ArrayList<>();
            ExecutorService joiners = Executors.newFixedThreadPool(2);
            try {
                for(int i=0;i<12;i++) preconnects.add(new Socket("127.0.0.1",server.getPort()));
                String[] names={"Host","Guest"};
                List<Future<String>> joined=new ArrayList<>();
                for(String name:names) joined.add(joiners.submit(() -> {
                    String t=token(request(room+"join",name,null));
                    check(request(room+"state",null,t).status==200,"Seat reaches state under speculative browser connections");
                    return t;
                }));
                long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(2);
                host=joined.get(0).get(limit-System.nanoTime(),TimeUnit.NANOSECONDS);
                guest=joined.get(1).get(limit-System.nanoTime(),TimeUnit.NANOSECONDS);
            } finally {
                for(Socket idle:preconnects) idle.close();
                joiners.shutdownNow();
            }
            check(!host.equals(guest),"Distinct seats");
            check(request(room+"state",null,null).status==403,"Private state");
            check(request(room+"move","50,50","bad-token").status==403,"Unknown seat cannot move");
            check(request(room+"move","100,100",host).status==200,"Host can play");
            check(request(room+"move","950,550",guest).status==200,"Guest can play");
            for(int i=0;i<10;i++){Thread.sleep(250); request(room+"state",null,guest);}
            Reply both=request(room+"state",null,host);
            check(coord(both,"Host","x")==100&&coord(both,"Guest","x")==950,"Both pilots moved");
            int before=coord(both,"Host","x");
            request(room+"move","75,50",guest);
            long deadline=System.nanoTime()+18_000_000_000L;
            Reply during=both;
            // No host request takes place in this interval; the guest alone advances the room.
            while(System.nanoTime()<deadline){Thread.sleep(250);during=request(room+"state",null,guest);}
            check(coord(during,"Guest","x")==75 && coord(during,"Guest","y")==50,"Guest continued while host client slept");
            check(coord(during,"Host","x")==before,"Host position after inactivity");
            check(token(request(room+"join","Host",host)).equals(host),"Host reclaimed seat");
            check(server.getPlayerCount()==2,"No duplicate pilot");
            server.setPublicListing(true);
            Reply info=request(origin+"/__catnmice/status",null,null);
            check(info.status==200 && "*".equals(info.cors) && info.body.contains(server.getHostId()) && info.body.contains("\"players\":2"),"Published lobby status");
            Reply join=request(origin+"/__catnmice/join",null,null);
            check(join.status==302 && join.location.equals(server.getJoinPath()),"Standard lobby handoff");
            server.setPublicListing(false);
            check(request(origin+"/__catnmice/join",null,null).status==404,"Returning to private hides lobby handoff");
            for(int i=2;i<server.getCapacity();i++)token(request(room+"join","Extra "+i,null));
            check(request(room+"join","Extra",null).status==409,"Capacity enforced");
        }
        boolean stopped=false;try{request(room+"probe",null,null);}catch(IOException expected){stopped=true;}
        check(stopped,"Stop closes listener");
        System.out.println("PASS: 2 concurrent joins and state reads amid 12 speculative browser sockets; guest continued during 18s host-client pause; seats survived; private/public handoff, capacity and shutdown verified.");
    }
}
