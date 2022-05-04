package com.teradata.streams.sitecoordinator.configurations;

import com.teradata.streams.sitecoordinator.advices.RestAuthenticationEntryPoint;
import com.teradata.streams.sitecoordinator.interceptors.CustomJwtAuthenticationConverter;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.authentication.builders.AuthenticationManagerBuilder;
import org.springframework.security.config.annotation.method.configuration.EnableGlobalMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.builders.WebSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configuration.WebSecurityConfigurerAdapter;
import org.springframework.security.crypto.password.MessageDigestPasswordEncoder;

@EnableWebSecurity
@EnableGlobalMethodSecurity(prePostEnabled = true, securedEnabled = true, proxyTargetClass = true)
public class SecurityConfig extends WebSecurityConfigurerAdapter {

    @Configuration
    @Order(1)
    public static class BasicAuthSecurityConfig extends WebSecurityConfigurerAdapter {

        @Value("${service.user.name}")
        private String serviceUserName;

        @Value("${service.user.password.encoded}")
        private String encodedServiceUserPassword;

        @Autowired
        private RestAuthenticationEntryPoint restAuthenticationEntryPoint;


       /**
        * Ignore security:
        * ----------------
        * Config to ignore endpoints that needn't be secured.
        * If the swagger endpoints are not ignored from spring security, then a login form
        * will be displayed when you hit the swagger url in the browser.
        * */
        @Override
        public void configure(WebSecurity web)  {
            web.ignoring().antMatchers(
                    "/v3/api-docs/**",
                    "/swagger-ui.html/**",
                    "/",
                    "/swagger-ui/**",
                    "/actuator/info",
                    "/actuator/health",
                    "/actuator/metrics");
        }

        /**
         * In-memory auth config for basic authentication:
         * -----------------------------------------------
         * Validates user provided credentials against the in-memory username/password configured here.
         * Note: The password must be encoded with BCryptPasswordEncoder before storing it in the secrets manager.
         *
         * Encode passwords using a SHA-256 hash.  This is a tradeoff between performance and security
         * since password checks from the Ingest Workers are done quite often.  See STREAMING-1529 for more details.
         */
        @Override
        @SuppressWarnings("deprecation")
        public void configure(AuthenticationManagerBuilder auth) throws Exception {
            auth.inMemoryAuthentication()
                    .passwordEncoder(new MessageDigestPasswordEncoder("SHA-256"))
                    .withUser(serviceUserName)
                    .password(encodedServiceUserPassword)
                    .roles("WORKER");
        }

        /**
         * Basic auth security config:
         * ---------------------------
         * This configuration will be applied to those requests that match the regex Matcher pattern of
         * requestMatcher object. Further, all valid requests that match the above pattern will be filtered using
         * antMatchers and appropriate authentication and authorization rules are applied. Any request that does not
         * match the specified patterns is denied access.
         * CSRF is disabled so that the CsrfFilter will not return a forbidden response when it does not find a csrf
         * token in the request header. By default, HttpSession will be enabled and Spring security skips
         * re-authentication of credentials if the request is already authenticated in the existing session.
         */
        @Override
        protected void configure(HttpSecurity http) throws Exception {
            // URIs that match this pattern will use BasicAuthSecurityConfig
            String[] requestMatcher={
                    "/api/v1/streams/metrics",
                    "/api/v1/streams/**/errors",
                    "/api/v1/streams/**/ingest-task",
                    "/api/v1/streams/**/column-metadata",
                    "/api/v1/streams/**/workers/**"};

            // This list contains URIs that need to be authenticated. Any request that matches the request matcher
            // but is not in this list will be denied access.
            String[] allowList = {"/api/v1/streams/**"};


            http
                    .csrf().disable()
                    .requestMatchers()
                    .antMatchers(requestMatcher)
                    .and()
                    .authorizeRequests()
                    .antMatchers(allowList).authenticated()
                    .anyRequest().denyAll()
                    .and()
                    .httpBasic()
                    .authenticationEntryPoint(restAuthenticationEntryPoint)
                    .and()
                    .exceptionHandling();

        }
    }

    /**
     * JWT auth security config:
     * -------------------------
     * This configuration will be applied to those requests that match the regex Matcher pattern of
     * requestMatcher object. Further, all valid requests that match the above pattern will be filtered using
     * antMatchers and appropriate authentication and authorization rules are applied. CSRF is disabled so that
     * the CsrfFilter will not return a forbidden response when it does not find a csrf token in the request header.
     * By default, HttpSession will be enabled and Spring security skips re-authentication of JWT token if the
     * request is already authenticated in the existing session. Whitelist new URLs by adding it in the
     * authorizeRequest's antMatchers. Any request that does not match the specified patterns is denied access.
     */
    @Configuration
    @Order(2)
    public static class JwtAuthSecurityConfig extends WebSecurityConfigurerAdapter {

        @Autowired
        private RestAuthenticationEntryPoint restAuthenticationEntryPoint;

        @Autowired
        private CustomJwtAuthenticationConverter customJwtAuthenticationConverter;


        @Override
        protected void configure(HttpSecurity http) throws Exception {
            // List of Mvc matchers that will use JwtAuthSecurityConfig
            String[] requestMatchers = {
                    "/api/v1/streams/**",
                    "/api/v1/systems/**",
                    "/actuator/caches/**"};
            // This list contains mvc matchers that need to be authenticated. Any request that matches the request
            // matcher but is not in this list will be denied access.
            String[] allowList = {
                    "/api/v1/streams/status",
                    "/api/v1/streams/configure",
                    "/api/v1/streams/perfdata", // TODO: remove this entire endpoint (see STREAMING-2805 for details)
                    "/api/v1/streams/start",
                    "/api/v1/streams/**/stop",
                    "/api/v1/systems/**",
                    "/actuator/caches/**"};

            http
                    .csrf().disable()
                    .requestMatchers()
                    .antMatchers(requestMatchers)
                    .and()
                    .exceptionHandling()
                    .authenticationEntryPoint(restAuthenticationEntryPoint)
                    .and()
                    .authorizeRequests()
                    .antMatchers(allowList).authenticated() // whitelist
                    .anyRequest().denyAll() // any request - blacklisted
                    .and()
                    .oauth2ResourceServer()
                    .jwt()
                    .jwtAuthenticationConverter(customJwtAuthenticationConverter);
        }
    }
}
