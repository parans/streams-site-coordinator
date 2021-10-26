package com.teradata.streams.sitecoordinator.interceptors;

import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.convert.converter.Converter;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Collections;

@Component
public class CustomJwtAuthenticationConverter implements Converter<Jwt, AbstractAuthenticationToken> {

    @Value("${jwt.claim.service-user.standard-subject}")
    private String serviceUserStandardSubjectClaim;

    @Value("${valid.stream.service-user.customer-id}")
    private String validCustomerId;

    @Value("${service.user.name}")
    private String validServiceUserName;

    @Override
    public AbstractAuthenticationToken convert(final Jwt jwt) {
        return new JwtAuthenticationToken(jwt, extractAuthorities(jwt));
    }

    private Collection<? extends GrantedAuthority> extractAuthorities(final Jwt jwt) {

        String sub = jwt.getClaim(serviceUserStandardSubjectClaim);
        GrantedAuthority grantedAuthority = this.mapAuthorities(sub);
        if (grantedAuthority == null) {
            return Collections.emptyList();
        }
        return Collections.singletonList(grantedAuthority);
    }

    private SimpleGrantedAuthority mapAuthorities(String sub) {

        if (sub.equals(validCustomerId+"|"+validServiceUserName)) {
            return new SimpleGrantedAuthority(StreamAuthorities.SERVICE);
        }
        return null;
    }
}
