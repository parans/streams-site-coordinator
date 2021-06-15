package com.teradata.streams.sitecoordinator.interceptors;

import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import net.minidev.json.JSONArray;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.convert.converter.Converter;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.stream.Collectors;

@Component
public class CustomJwtAuthenticationConverter implements Converter<Jwt, AbstractAuthenticationToken> {

    @Value("${jwt.claim.service-user.roles}")
    private String serviceUserRolePath;

    @Value("${valid.stream.service-user.roles}")
    private String validServiceUserRoles;

    @Override
    public AbstractAuthenticationToken convert(final Jwt jwt) {
        return new JwtAuthenticationToken(jwt, extractAuthorities(jwt));
    }

    private Collection<? extends GrantedAuthority> extractAuthorities(final Jwt jwt) {

        JSONArray jsonArray = jwt.getClaim(serviceUserRolePath);

        return jsonArray.stream()
                .map(this::mapAuthorities)
                .collect(Collectors.toList());
    }

    private SimpleGrantedAuthority mapAuthorities(Object role) {

        if (validServiceUserRoles.contains(role.toString())) {
            return new SimpleGrantedAuthority(StreamAuthorities.SERVICE);
        }

        return null;
    }
}
