package com.kitchen.demo.service;

import java.util.concurrent.StructuredTaskScope;

public class ScopedValueExample {

    public static final ScopedValue<String> SV = ScopedValue.newInstance();
     static void main() {
         ScopedValue.where(SV, "my data").run(() -> {
             try (var scope = StructuredTaskScope.open()) {
                 System.out.println(SV.get()); // "my data"
                 scope.fork(() -> System.out.println(SV.get())); // "my data"
                 scope.join();
             } catch (InterruptedException e) {
                 throw new RuntimeException(e);
             }
         });
    }
}
