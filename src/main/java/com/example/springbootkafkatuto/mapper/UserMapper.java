package com.example.springbootkafkatuto.mapper;

import com.example.springbootkafkatuto.dtos.UserDTO;
import com.example.springbootkafkatuto.model.User;

public class UserMapper {
    public static UserDTO toDto(User user){
        UserDTO dto = new UserDTO();
        dto.setId(user.getId());
        dto.setName(user.getName());
        dto.setLastName(user.getLastName());
        dto.setEmail(user.getEmail());
        return dto;
    }

}
