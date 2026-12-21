package nt132;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static nt132.InventoryTopology.*;
import static org.junit.jupiter.api.Assertions.*;

class TopologyTest {
    @TempDir Path dir;
    TopologyTestDriver driver;
    TestInputTopic<String,String> a,b;
    TestOutputTopic<String,String> result,events;
    AtomicBoolean ready=new AtomicBoolean(true);
    String id="p";

    @BeforeEach void open() {
        var p=new Properties();
        p.put("application.id","test");
        p.put("bootstrap.servers","dummy:9092");
        p.put("state.dir",dir.toString());
        p.put("statestore.cache.max.bytes",0L);
        p.put("default.key.serde",Serdes.StringSerde.class);
        p.put("default.value.serde",Serdes.StringSerde.class);
        driver=new TopologyTestDriver(new InventoryTopology("a","b","c","d",2,10000,1000).build(ready::get),p);
        a=driver.createInputTopic("a",new StringSerializer(),new StringSerializer());
        b=driver.createInputTopic("b",new StringSerializer(),new StringSerializer());
        result=driver.createOutputTopic("c",new StringDeserializer(),new StringDeserializer());
        events=driver.createOutputTopic("d",new StringDeserializer(),new StringDeserializer());
    }
    @AfterEach void close(){ if(driver!=null)driver.close(); }
    String key(){return "{\"product_id\":\""+id+"\"}";}
    void write(TestInputTopic<String,String> t,int stock,int version,String op) {
        t.pipeInput(key(),"{\"op\":\""+op+"\",\"after\":{\"product_id\":\""+id+"\",\""+
            (t==a?"stock":"stock_after")+"\":"+stock+",\"version\":"+version+"}}");
    }
    void inv(int n,int v){ write(a,n,v,"u"); }
    void view(int n,int v){ write(b,n,v,"u"); }
    void waitMs(long ms){driver.advanceWallClockTime(Duration.ofMillis(ms));}
    String field(String k){return parse(driver.<String,String>getKeyValueStore(STORE).get(id)).path(k).asText();}
    String status(){return field("status");}
    @ParameterizedTest @ValueSource(strings={"r","c","u"}) void parseOperation(String op){
        write(a,10,2,op); assertEquals("10",field("inventory_stock"));
    }
    @Test void deletion(){inv(1,0);view(1,0);a.pipeInput(key(),"{\"op\":\"d\"}");assertEquals("MISSING_INVENTORY",field("mismatch_type"));}
    @Test void tombstone(){inv(1,0);a.pipeInput(key(),(String)null);assertNull(driver.getKeyValueStore(STORE).get(id));}
    @Test void match(){inv(1,0);view(1,0);assertEquals("CONSISTENT",status());}
    @Test void stock(){inv(30,2);view(80,1);assertEquals("-50",field("difference"));assertEquals("50",field("absolute_difference"));}
    @Test void version(){inv(30,2);view(30,1);assertEquals("VERSION_MISMATCH",field("mismatch_type"));}
    @Test void conflict(){inv(30,1);view(80,1);assertEquals("SAME_VERSION_DIFFERENT_STOCK",field("mismatch_type"));}
    @Test void missingInventory(){view(0,0);assertEquals("MISSING_INVENTORY",field("mismatch_type"));}
    @Test void missingView(){inv(0,0);assertEquals("MISSING_STOCK_VIEW",field("mismatch_type"));}
    @Test void shortDelay(){inv(0,0);waitMs(9999);assertEquals("PENDING",status());assertTrue(events.isEmpty());}
    @Test void longDelay(){inv(0,0);waitMs(11000);assertEquals("INCONSISTENT",status());}
    @Test void idle(){inv(0,0);waitMs(10000);assertEquals("InventoryDiscrepancyDetected",parse(events.readValue()).get("event_type").asText());}
    @Test void fastRecovery(){inv(1,0);waitMs(5000);view(1,0);waitMs(11000);assertTrue(events.isEmpty());}
    @Test void recovery(){inv(1,0);waitMs(11000);view(1,0);var e=parse(events.readValue());var r=parse(events.readValue());
        assertEquals(e.get("alert_id"),r.get("alert_id"));assertEquals("RESOLVED",r.get("status").asText());assertEquals("CONSISTENT",status());}
    @Test void oneAlert(){inv(0,0);waitMs(11000);inv(2,1);waitMs(30000);assertEquals(1,events.getQueueSize());}
    @Test void oneResolution(){inv(0,0);waitMs(11000);view(0,0);view(0,0);assertEquals(2,events.getQueueSize());}
    @Test void stale(){inv(20,2);inv(30,1);assertEquals("20",field("inventory_stock"));}
    @Test void duplicate(){inv(30,1);inv(30,1);assertEquals(1,result.getQueueSize());}
    @Test void independent(){inv(1,0);id="q";inv(2,0);view(2,0);waitMs(12000);assertEquals("p",events.readKeyValue().key);assertTrue(events.isEmpty());}
    @Test void snapshotGap(){ready.set(false);write(a,2,0,"r");waitMs(60000);assertEquals("INITIALIZING",status());write(b,2,0,"r");ready.set(true);waitMs(20000);assertTrue(events.isEmpty());}
    @Test void malformed(){a.pipeInput(key(),"bad");a.pipeInput(key(),"{\"op\":\"u\"}");assertTrue(result.isEmpty());inv(5,1);assertEquals("5",field("inventory_stock"));}
    @Test void continuous(){inv(1,0);waitMs(6000);inv(2,1);waitMs(4000);assertEquals("INCONSISTENT",status());}
}
