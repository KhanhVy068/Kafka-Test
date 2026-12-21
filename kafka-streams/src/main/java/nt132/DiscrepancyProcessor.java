package nt132;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import static nt132.InventoryTopology.*;

final class DiscrepancyProcessor implements Processor<String,String,String,String> {
    private final long threshold, interval;
    private final BooleanSupplier ready;
    private ProcessorContext<String,String> context;
    private KeyValueStore<String,String> states, pending;

    DiscrepancyProcessor(long threshold, long interval, BooleanSupplier ready) {
        this.threshold=threshold;
        this.interval=interval;
        this.ready=ready;
    }

    public void init(ProcessorContext<String,String> ctx) {
        context=ctx;
        states=ctx.getStateStore(STORE);
        pending=ctx.getStateStore(DUE);
        ctx.schedule(Duration.ofMillis(interval),PunctuationType.WALL_CLOCK_TIME,this::tick);
    }

    private static String iso(long ms) { return Instant.ofEpochMilli(ms).toString(); }
    private void emit(String id,ObjectNode record,long now) {
        context.forward(new Record<>(id,record==null?null:record.toString(),now));
    }

    private void save(String id,ObjectNode state,String status,long now) {
        state.put("schema_version",1).put("status",status).put("current_status",status)
             .put("updated_at",iso(now)).put("last_updated_at",iso(now)).put("threshold_ms",threshold);
        states.put(id,state.toString());
        emit(id,state,now);
    }

    private void alert(String id,ObjectNode state,boolean resolved,long now) {
        var event=state.deepCopy().put("schema_version",1)
            .put("event_type",resolved?"InventoryDiscrepancyResolved":"InventoryDiscrepancyDetected")
            .put("event_id",UUID.randomUUID().toString()).put("timestamp",iso(now))
            .put("duration_ms",now-state.path("since_ms").asLong())
            .put("status",resolved?"RESOLVED":"INCONSISTENT");
        emit(id,event,now);
    }

    public void process(Record<String,String> record) {
        var id=record.key();
        long now=context.currentSystemTimeMs();
        String stored=states.get(id);
        var old=stored==null?JSON.createObjectNode():parse(stored);
        boolean emitted=old.path("alert_emitted").asBoolean();
        boolean deleted=record.value()==null;
        var state=deleted?JSON.createObjectNode().put("product_id",id).put("inventory_present",false)
              .put("stock_view_present",false).put("mismatch_type","BOTH_DELETED"):parse(record.value());
        // Repeated materializations must not change the incident clock.
        if (record.value()!=null && record.value().equals(old.path("joined").asText())) return;
        state.put("joined",record.value());
        for (String k:new String[]{"since_ms","first_mismatch_at","alert_id"}) state.set(k,old.get(k));
        state.put("alert_emitted",emitted);
        if (deleted || "CONSISTENT".equals(state.path("mismatch_type").asText())) {
            pending.delete(id);
            if (emitted) {
                state.put("recovered_at",iso(now));
                alert(id,state,true,now);
            }
            if (deleted) {
                states.delete(id);
                emit(id,null,now);
            } else {
                state.put("alert_emitted",false).putNull("since_ms").putNull("first_mismatch_at").putNull("alert_id");
                save(id,state,"CONSISTENT",now);
            }
        } else if (emitted) {
            save(id,state,"INCONSISTENT",now);
        } else {
            pending.put(id,"1");
            if (!state.hasNonNull("since_ms") && ready.getAsBoolean())
                state.put("since_ms",now).put("first_mismatch_at",iso(now));
            save(id,state,state.hasNonNull("since_ms")?"PENDING":"INITIALIZING",now);
        }
    }

    private void tick(long now) {
        if (!ready.getAsBoolean()) return;
        var keys=new ArrayList<String>();
        try (var it=pending.all()) {
            while (it.hasNext()) keys.add(it.next().key);
        }
        for (String id:keys) {
            var state=parse(states.get(id));
            if (!state.hasNonNull("since_ms")) {
                state.put("since_ms",now).put("first_mismatch_at",iso(now));
                save(id,state,"PENDING",now);
            } else if (now-state.get("since_ms").asLong()>=threshold) {
                pending.delete(id);
                state.put("alert_emitted",true).put("alert_id",UUID.randomUUID().toString());
                save(id,state,"INCONSISTENT",now);
                alert(id,state,false,now);
            }
        }
    }
}
