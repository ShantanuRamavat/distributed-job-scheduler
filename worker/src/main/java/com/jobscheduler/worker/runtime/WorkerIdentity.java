package com.jobscheduler.worker.runtime;

import com.jobscheduler.worker.WorkerProperties;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.util.UUID;

/** Unique per process start, so a restarted container never reuses a dead worker's identity. */
@Component
public class WorkerIdentity {

    private final String id;
    private final String host;

    public WorkerIdentity(WorkerProperties props) {
        this.host = hostname();
        this.id = props.id() != null && !props.id().isBlank()
                ? props.id()
                : host + "-" + UUID.randomUUID().toString().substring(0, 6);
    }

    public String id() {
        return id;
    }

    public String host() {
        return host;
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown";
        }
    }
}
