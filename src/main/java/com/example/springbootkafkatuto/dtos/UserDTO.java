package com.example.springbootkafkatuto.dtos;

import lombok.Data;

@Data
public class UserDTO {

    private Long id;
    private String name;
    private String lastName;
    private String email;


}
