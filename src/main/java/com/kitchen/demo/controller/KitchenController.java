package com.kitchen.demo.controller;

import com.kitchen.demo.model.*;
import com.kitchen.demo.service.KitchenService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.StructuredTaskScope;

@RestController
@RequestMapping("/api")
public class KitchenController {

    @Autowired
    KitchenService kitchenService;

    @GetMapping("/chefs")
    public List<Chef> fetchChefs() throws InterruptedException {
        return kitchenService.fetchChef();
    }

    @GetMapping("/orders")
    public List<Order> fetchOrders() throws InterruptedException {
        //1sec
        final var chefs = kitchenService.fetchChef();
        //5 * 500 = 2.5 sec
        return chefs.stream().map(chef -> kitchenService.fetchOrders(chef)).toList();
    }

    @GetMapping("/chefs-async")
    public CompletableFuture<List<Chef>> fetchChefAsync() throws Exception {
        return kitchenService.fetchChefAsync();
    }

    @GetMapping("/orders-async")
    public CompletableFuture<List<Order>> fetchOrdersAsync() throws InterruptedException {
        //1 sec
        final var chefsFuture = kitchenService.fetchChefAsync();
        return chefsFuture.thenApplyAsync(chefs -> {
            List<CompletableFuture<Order>> orderFuture = chefs.stream().map(chef -> kitchenService.fetchOrdersAsync(chef)).toList();
            return orderFuture.stream().map(CompletableFuture::join).toList();
        });
    }

    @GetMapping("/orders-st")
    public List<Order> fetchOrdersST() throws InterruptedException {
        final var chefsFuture = kitchenService.fetchChef();
        try(var scope = StructuredTaskScope.open()){
            final var orders = chefsFuture.stream().map(chef -> scope.fork(() -> kitchenService.fetchOrders(chef))).toList();
            scope.join();

            return orders.stream()
                    .map(StructuredTaskScope.Subtask::get)
                    .toList();
        }
    }


    @GetMapping("/chefs/structured")
    public List<ChefOrder> fetchAllOrdersWithStructuredTaskScope() {
        return kitchenService.fetchAllChefOrdersWithStructuredTaskScope();
    }

    @GetMapping("/scopedvalue/concurrent/{chef}/{dish}")
    public String scopedValueConcurrentDemo(@PathVariable String chef, @PathVariable String dish) {
        return kitchenService.demonstrateScopedValueWithStructuredConcurrency(chef, dish);
    }



    @GetMapping("/threadlocal/concurrent/{chef}/{dish}")
    public String threadLocalConcurrentDemo(@PathVariable String chef, @PathVariable String dish) {
        return kitchenService.demonstrateThreadLocalWithStructuredConcurrency(chef, dish);
    }


}
