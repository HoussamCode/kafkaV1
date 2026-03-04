package com.example.springbootkafkatuto.service;

import com.example.springbootkafkatuto.dtos.UserDTO;
import com.example.springbootkafkatuto.kafka.UserEventProducer;
import com.example.springbootkafkatuto.mapper.UserMapper;
import com.example.springbootkafkatuto.model.User;
import com.example.springbootkafkatuto.repository.UserRepository;
import org.springframework.stereotype.Service;


import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.stream.Collectors;

@Service
public class UserServiceImpl implements UserService{

    private final UserRepository userRepository;
    private final UserEventProducer userEventProducer;


    public UserServiceImpl(UserRepository userRepository, UserEventProducer userEventProducer) {
        this.userRepository = userRepository;
        this.userEventProducer = userEventProducer;
    }

    @Override
    public List<UserDTO> getAllUsers(){
        return userRepository.findAll()
                .stream()
                .map(UserMapper::toDto)
                .collect(Collectors.toList());
    }
    @Override
    public UserDTO getUserById(Long id){
        return userRepository.findById(id)
                .map(UserMapper::toDto)
                .orElseThrow(() -> new RuntimeException("User not found with id: " + id));
    }
    @Override
    public User createUser(User user){
        if (user.getEmail()==null || user.getEmail().isEmpty()){
            throw new IllegalArgumentException("Email is obligatory");
        }
        if (userRepository.existsByEmail(user.getEmail())){
            throw new IllegalArgumentException("Email already exists");
        }

        user.setCreatedAt(LocalDateTime.now().truncatedTo(ChronoUnit.MINUTES));
        User savedUser = userRepository.save(user);

        // pour qu'il publie l'event d'ajout a kafka
        userEventProducer.publishUserCreatedEvent(savedUser);

        return savedUser;
    }
    @Override
    public User updateUser(Long id, User user){
        User existingUser = userRepository.findById(id).orElseThrow(() -> new RuntimeException("User introuvable"));
        if (user.getName()!= null) {
            existingUser.setName(user.getName());
        }
        if (user.getLastName()!= null) {
            existingUser.setLastName(user.getLastName());
        }
        if (user.getEmail()!= null) {
            existingUser.setEmail(user.getEmail());
        }
        if (user.getPassword()!= null) {
            existingUser.setPassword(user.getPassword());
        }


        if (user.getRole()!=null){
            existingUser.setRole(user.getRole());
        }
        User updatedUser = userRepository.save(existingUser);
        // pour publier l'event d'update a kafka
        userEventProducer.publishUserUpdatedEvent(updatedUser);
        return updatedUser;
    }
    @Override
    public void deleteUser(Long id){
        userRepository.deleteById(id);

        // pour publier l'event de suppression a kafka
        userEventProducer.publishUserDeletedEvent(id);
    }


}


