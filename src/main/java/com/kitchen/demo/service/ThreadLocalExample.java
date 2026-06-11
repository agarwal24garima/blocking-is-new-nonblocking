package com.kitchen.demo.service;

import java.util.concurrent.StructuredTaskScope;

public class ThreadLocalExample {

    public static final ThreadLocal<String> TL = new ThreadLocal<>();
     static void main() throws InterruptedException {
        TL.set("my data");
        try (var scope = StructuredTaskScope.open()) {
            System.out.println("T1: " + TL.get()); // "my data"
            scope.fork(() -> System.out.println("T2: " + TL.get())); // null
            scope.join();
        }
    }
}
