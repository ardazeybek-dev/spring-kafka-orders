package com.ardazeybek.inventory;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

@Entity
public class Product {

    @Id
    private String id;

    private int stock;

    protected Product() {
    }

    public Product(String id, int stock) {
        this.id = id;
        this.stock = stock;
    }

    /** Takes the quantity out of stock if there is enough; returns false otherwise. */
    public boolean reserve(int quantity) {
        if (stock < quantity) {
            return false;
        }
        stock -= quantity;
        return true;
    }

    public String getId() {
        return id;
    }

    public int getStock() {
        return stock;
    }
}
