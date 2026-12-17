package cn.hm.event.messaging;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.*;
import java.util.Collections;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

@Component
public class MessageTracing {
    private final OpenTelemetry telemetry;
    public MessageTracing(ObjectProvider<OpenTelemetry> provider){this.telemetry=provider.getIfAvailable(OpenTelemetry::noop);}
    @FunctionalInterface public interface Work{void run()throws Exception;}
    public void consume(String parent,Work work)throws Exception{
        consumeBatch(Collections.singletonList(parent), work);
    }
    public void consumeBatch(List<String> parents, Work work) throws Exception {
        var builder = telemetry.getTracer("eventfulfill").spanBuilder("mq.consume").setSpanKind(SpanKind.CONSUMER);
        SpanContext first = remote(parents.get(0));
        builder.setParent(first.isValid() ? Context.root().with(Span.wrap(first)) : Context.root());
        for (String parent : parents.subList(1, parents.size())) {
            SpanContext linked = remote(parent);
            if (linked.isValid()) builder.addLink(linked);
        }
        Span span = builder.startSpan();
        try(Scope ignored=span.makeCurrent()){work.run();}
        catch(Exception error){span.setStatus(StatusCode.ERROR);span.setAttribute("error.type",error.getClass().getSimpleName());throw error;}
        finally{span.end();}
    }

    private static SpanContext remote(String parent) {
        if (parent == null || !parent.matches("00-[a-f0-9]{32}-[a-f0-9]{16}-0[01]")) {
            return SpanContext.getInvalid();
        }
        String[] fields = parent.split("-");
        return SpanContext.createFromRemoteParent(fields[1], fields[2],
            fields[3].equals("01") ? TraceFlags.getSampled() : TraceFlags.getDefault(), TraceState.getDefault());
    }
}
