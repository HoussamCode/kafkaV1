package com.example.springbootkafkatuto.repository;

import com.example.springbootkafkatuto.model.User;
import org.springframework.data.jpa.repository.JpaRepository;

public interface UserRepository extends JpaRepository<User, Long> {
    Boolean existsByEmail(String email);
}

