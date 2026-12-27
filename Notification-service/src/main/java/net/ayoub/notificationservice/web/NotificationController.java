package net.ayoub.notificationservice.web;

import lombok.RequiredArgsConstructor;
import net.ayoub.notificationservice.entities.Notification;
import net.ayoub.notificationservice.repositories.NotificationRepository;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/notifications")
@RequiredArgsConstructor
public class NotificationController {
    private final NotificationRepository repository;

    @GetMapping("/mine")
    @PreAuthorize("hasAuthority('CLIENT')")
    public List<Notification> mine(JwtAuthenticationToken auth) {
        return repository.findByOwnerSubOrderByCreatedAtDesc(auth.getToken().getSubject());
    }
}
