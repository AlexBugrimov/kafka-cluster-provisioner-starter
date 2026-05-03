package ru.dev.bug.kafka.cluster.provisioner.annotation;

public enum ClusterType {

    DEFAULT("default"),
    KL1("kl1"),
    KL2("kl2");

    private final String id;

    ClusterType(String id) {
        this.id = id;
    }

    public String getId() {
        return id;
    }
}