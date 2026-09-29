package com.ardazeybek.inventory;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

import java.util.Optional;

public interface ProductRepository extends JpaRepository<Product, String> {

    /**
     * SELECT ... FOR UPDATE: listener threads working on different partitions can order the
     * same product at the same time. The row lock makes them take turns until the transaction
     * ends, so two threads can never both read "5 left" and both subtract from it.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select p from Product p where p.id = :id")
    Optional<Product> findForUpdate(String id);
}
