package com.kitchen.demo.model;

public record ChefOrder(Chef chef, Order order, DishOrdered dishOrdered, Object pantryStocked) {
}
