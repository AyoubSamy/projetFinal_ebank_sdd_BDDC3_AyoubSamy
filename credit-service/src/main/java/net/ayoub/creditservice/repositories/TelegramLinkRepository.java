package net.ayoub.creditservice.repositories;

import net.ayoub.creditservice.entities.TelegramLink;
import net.ayoub.creditservice.entities.TelegramLinkCode;
import org.springframework.data.jpa.repository.JpaRepository;
public interface TelegramLinkRepository extends JpaRepository<TelegramLink, Long> {}

