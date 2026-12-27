package net.ayoub.creditservice.repositories;

import net.ayoub.creditservice.entities.TelegramLink;
import net.ayoub.creditservice.entities.TelegramLinkCode;
import org.springframework.data.jpa.repository.JpaRepository;

public interface TelegramLinkCodeRepository extends JpaRepository<TelegramLinkCode, String> {}
