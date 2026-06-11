package com.kitchen.demo.service;

import com.kitchen.demo.model.Chef;
import com.kitchen.demo.model.ChefOrder;
import com.kitchen.demo.model.DishOrdered;
import com.kitchen.demo.model.Order;
import lombok.SneakyThrows;
import org.springframework.stereotype.Service;

import java.lang.ScopedValue;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static java.util.concurrent.CompletableFuture.supplyAsync;

@Service
@SuppressWarnings("preview")
public class KitchenService {

    private final List<Chef> chef = IntStream.range(0,5)
            .mapToObj(i -> new Chef("Chef "+ i))
            .toList();

    public List<Chef> fetchChef() throws InterruptedException {
        Thread.sleep(1000);
        return chef;
    }

    @SneakyThrows
    public Order fetchOrders(Chef chef) {
        Thread.sleep(500);
        return new Order(new Random().nextLong(), chef);
    }


    public CompletableFuture<List<Chef>> fetchChefAsync() {
        return supplyAsync(() -> chef , CompletableFuture.delayedExecutor(1_000, TimeUnit.MILLISECONDS));
    }


    public CompletableFuture<Order> fetchOrdersAsync(Chef chef) {
        return supplyAsync(() -> new Order(new Random().nextLong(), chef) , CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));
    }

    @SneakyThrows
    public ChefOrder fetchChefOrderWithStructuredTaskScope(Chef chef) {

        try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAll())) {
            var orderTask = scope.fork(() -> {
                Thread.sleep(500);
                return fetchOrders(chef);
            });

            // Task 2: Fetch recipes/dishes
            var dishTask = scope.fork(() -> {
                Thread.sleep(300);
                return new DishOrdered(List.of("Pasta Carbonara", "Caesar Salad", "Tiramisu"));
            });

            var pantry = scope.fork(() -> {
                Thread.sleep(80);
                throw new RuntimeException("Pantry check failed: missing ingredients");
            });

            // Join all tasks and handle results
            scope.join();
            return new ChefOrder(chef, orderTask.get(), dishTask.get(), pantry.get());
        }
    }

    @SneakyThrows
    public List<ChefOrder> fetchAllChefOrdersWithStructuredTaskScope() {

        try (var scope = StructuredTaskScope.open()) {
            List<StructuredTaskScope.Subtask<ChefOrder>> tasks = chef.stream()
                    .map(chef -> scope.fork(() -> fetchChefOrderWithStructuredTaskScope(chef)))
                    .toList();

            scope.join();

            return tasks.stream()
                    .map(StructuredTaskScope.Subtask::get)
                    .toList();
        }
    }


    // ScopedValue declarations for demonstration
    private static final ScopedValue<String> CURRENT_CHEF = ScopedValue.newInstance();
    private static final ScopedValue<String> ORDER_ID = ScopedValue.newInstance();


    @SneakyThrows
    public String demonstrateScopedValueWithStructuredConcurrency(String chefName, String dishName) {
        return ScopedValue.where(CURRENT_CHEF, chefName).call(() ->
                ScopedValue.where(ORDER_ID, "Order-" + System.currentTimeMillis()).call(() -> {
                    try (var scope = StructuredTaskScope.open()) {
                        // Task 1: Fetch recipe with scoped values accessible
                        var recipeTask = scope.fork(() -> {
                            Thread.sleep(200);
                            String chef = CURRENT_CHEF.get();
                            String reqId = ORDER_ID.get();
                            return String.format("Recipe for [%s] by [%s] under request [%s]", dishName, chef, reqId);
                        });

                        // Task 2: Check pantry with scoped values accessible
                        var pantryTask = scope.fork(() -> {
                            Thread.sleep(150);
                            String chef = CURRENT_CHEF.get();
                            String reqId = ORDER_ID.get();
                            return String.format("Pantry check by [%s] for request [%s]: All ingredients available", chef, reqId);
                        });

                        // Task 3: Estimate prep time with scoped values
                        var prepTimeTask = scope.fork(() -> {
                            Thread.sleep(100);
                            String chef = CURRENT_CHEF.get();
                            long prepTime = 45; // minutes
                            return String.format("Chef [%s] estimates prep time: %d minutes", chef, prepTime);
                        });

                        scope.join();

                        return recipeTask.get() + " | " + pantryTask.get() + " | " + prepTimeTask.get();
                    }
                })
        );
    }

    //ThreadLocal declaration
    public static final ThreadLocal<String> CURRENT_CHEF_TL = new ThreadLocal<>();
    public static final ThreadLocal<String> ORDER_ID_TL = new ThreadLocal<>();


    @SneakyThrows
    public String demonstrateThreadLocalWithStructuredConcurrency(String chefName, String dishName) {
        CURRENT_CHEF_TL.set(chefName);
        ORDER_ID_TL.set("Order-" + System.currentTimeMillis());
        try {
            try (var scope = StructuredTaskScope.open()) {
                // Task 1: Fetch recipe using ThreadLocal
                var recipeTask = scope.fork(() -> {
                    Thread.sleep(200);
                    String chef = CURRENT_CHEF_TL.get();
                    String reqId = ORDER_ID_TL.get();
                    return String.format("Recipe for [%s] by [%s] under request [%s]", dishName, chef, reqId);
                });

                // Task 2: Check pantry using ThreadLocal
                var pantryTask = scope.fork(() -> {
                    Thread.sleep(150);
                    String chef = CURRENT_CHEF_TL.get();
                    String reqId = ORDER_ID_TL.get();
                    return String.format("Pantry check by [%s] for request [%s]: All ingredients available", chef, reqId);
                });

                // Task 3: Estimate prep time using ThreadLocal
                var prepTimeTask = scope.fork(() -> {
                    Thread.sleep(100);
                    CURRENT_CHEF_TL.set("Chef_2");
                    String chef = CURRENT_CHEF_TL.get();
                    long prepTime = 45; // minutes
                    return String.format("Chef [%s] estimates prep time: %d minutes", chef, prepTime);
                });

                scope.join();

                return recipeTask.get() + " | " + pantryTask.get() + " | " + prepTimeTask.get();
            }
        } finally {
            // Clear ThreadLocal values to avoid leaks
            CURRENT_CHEF_TL.remove();
            ORDER_ID_TL.remove();
        }
    }

}

