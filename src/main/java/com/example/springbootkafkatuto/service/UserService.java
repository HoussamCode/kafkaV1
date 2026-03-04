package com.example.springbootkafkatuto.service;

import com.example.springbootkafkatuto.dtos.UserDTO;
import com.example.springbootkafkatuto.model.User;

import java.util.List;

public interface UserService {

    List<UserDTO> getAllUsers();
    UserDTO getUserById(Long id);
    User createUser(User user);
    User updateUser(Long id, User user);
    void deleteUser(Long id);
}
