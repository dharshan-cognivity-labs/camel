package com.workflow.camel.routes;

import com.workflow.camel.model.OAuthConfig;
import com.workflow.camel.model.WorkflowExecutionRequest;
import com.workflow.camel.model.WorkflowExecutionResponse;
import com.workflow.camel.processor.TransformationProcessor;
import com.workflow.camel.service.CamelTransformationService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.model.dataformat.JsonLibrary;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Main workflow route builder for Coupa integration
 * Handles OAuth token generation, SIM API calls, data transformation, and output generation
 */
@Component
public class WorkflowRouteBuilder extends RouteBuilder {
    private static final Logger log = LoggerFactory.getLogger(WorkflowRouteBuilder.class);

    @Autowired(required = false)
    private CamelTransformationService camelTransformationService;

    @Override
    public void configure() throws Exception {
        // REST API endpoint to receive workflow execution requests
        restConfiguration()
            .component("servlet")
            .host("localhost")
            .port(8080)
            .contextPath("/camel")
            .dataFormatProperty("prettyPrint", "true")
            .bindingMode(RestBindingMode.json);

        // Global exception handler for workflow execution route
        // NOTE: onException must be defined before any from() routes
        // Exclude OAuth and SIM API test routes from global exception handler to avoid interference
        onException(Exception.class)
            .onWhen(exchange -> {
                // Don't handle exceptions for test routes - let them handle their own errors
                String routeId = exchange.getFromRouteId();
                return routeId == null || (!routeId.contains("testOAuth") && !routeId.contains("testSimApi"));
            })
            .handled(true)
            .process(exchange -> {
                Exception exception = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
                if (exception == null) {
                    exception = exchange.getIn().getHeader(Exchange.EXCEPTION_CAUGHT, Exception.class);
                }
                
                String errorMessage = "Unknown error";
                int httpStatusCode = 500;
                
                if (exception != null) {
                    errorMessage = exception.getMessage();
                    if (errorMessage == null || errorMessage.isEmpty()) {
                        errorMessage = exception.getClass().getSimpleName();
                    }
                    
                    // Handle HTTP operation failures with user-friendly messages
                    if (exception instanceof org.apache.camel.http.base.HttpOperationFailedException) {
                        org.apache.camel.http.base.HttpOperationFailedException httpEx = 
                            (org.apache.camel.http.base.HttpOperationFailedException) exception;
                        httpStatusCode = httpEx.getStatusCode();
                        String responseBody = httpEx.getResponseBody();
                        String pathHint = "";
                        try {
                            String uri = httpEx.getUri();
                            if (uri != null && !uri.isEmpty()) {
                                pathHint = " Requested URL: " + uri + ".";
                            }
                        } catch (Exception ignored) { /* ignore */ }
                        if (httpStatusCode == 404) {
                            errorMessage = "Data source endpoint not found (404). The API path may be wrong or the endpoint does not exist."
                                + pathHint
                                + " Check your Data Source configuration and use a valid path (e.g. /api/v1/invoices, /api/v1/purchase-orders, /api/v1/requisitions).";
                        } else if (httpStatusCode == 401) {
                            errorMessage = "Data source returned Unauthorized (401). Check your credentials, OAuth config, or API key.";
                        } else if (httpStatusCode == 403) {
                            errorMessage = "Data source returned Forbidden (403). You may not have permission to access this endpoint.";
                        } else if (httpStatusCode >= 400 && httpStatusCode < 500) {
                            errorMessage = "Data source returned an error (" + httpStatusCode + ")." + pathHint + " Check your request and configuration.";
                        } else if (httpStatusCode >= 500) {
                            errorMessage = "Data source server error (" + httpStatusCode + "). The remote server may be down or overloaded. Try again later.";
                        } else {
                            errorMessage = "Data source request failed: HTTP " + httpEx.getStatusCode() + " " + httpEx.getStatusText();
                        }
                        // Append short detail from response only if it's not HTML (e.g. "Cannot GET /api/datas")
                        if (responseBody != null && !responseBody.isEmpty() && !responseBody.trim().toLowerCase().startsWith("<!doctype")) {
                            String oneLine = responseBody.replaceAll("\\s+", " ").trim();
                            if (oneLine.length() > 200) {
                                oneLine = oneLine.substring(0, 197) + "...";
                            }
                            errorMessage += " " + oneLine;
                        } else if (responseBody != null && responseBody.contains("Cannot GET ") && responseBody.contains("</pre>")) {
                            int start = responseBody.indexOf("Cannot GET ");
                            int end = responseBody.indexOf("</pre>", start);
                            if (start >= 0 && end > start) {
                                String pathPart = responseBody.substring(start, end).trim();
                                errorMessage += " The server reported: " + pathPart + ".";
                            }
                        }
                    } else if (exception.getCause() != null) {
                        String causeMessage = exception.getCause().getMessage();
                        if (causeMessage != null && !causeMessage.isEmpty()) {
                            errorMessage += " (Caused by: " + causeMessage + ")";
                        }
                    }
                }
                
                log.error("Workflow execution failed: {}", errorMessage, exception);
                
                // Build error response as JSON string directly to avoid serialization issues
                try {
                    // Escape JSON special characters
                    String safeMessage = errorMessage
                        .replace("\\", "\\\\")
                        .replace("\"", "\\\"")
                        .replace("\n", "\\n")
                        .replace("\r", "\\r")
                        .replace("\t", "\\t");
                    // Use friendly message as-is when it already explains the failure (e.g. 404); otherwise prefix
                    boolean isFriendlyMessage = errorMessage.startsWith("Data source ")
                        || errorMessage.startsWith("No data source");
                    String messageForResponse = isFriendlyMessage ? safeMessage : "Workflow execution failed: " + safeMessage;
                    String jsonResponse = String.format(
                        "{\"status\":\"failed\",\"message\":\"%s\",\"data\":null,\"metadata\":null}",
                        messageForResponse
                    );
                    
                    // Set response body and headers on IN message (Camel 3.x+ uses IN for responses)
                    exchange.getIn().setBody(jsonResponse);
                    exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, httpStatusCode);
                    exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
                    exchange.getIn().removeHeader(Exchange.CONTENT_LENGTH);
                    
                    // Stop further processing
                    exchange.setRouteStop(true);
                    
                    log.info("Exception handler setting error response: status={}, message={}, body length={}", 
                        httpStatusCode, errorMessage, jsonResponse.length());
                } catch (Exception e) {
                    log.error("Failed to create error response JSON", e);
                    // Ultimate fallback - simple JSON
                    String fallbackJson = "{\"status\":\"failed\",\"message\":\"Internal server error\",\"data\":null}";
                    exchange.getIn().setBody(fallbackJson);
                    exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
                    exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 500);
                    exchange.getIn().removeHeader(Exchange.CONTENT_LENGTH);
                    exchange.setRouteStop(true);
                }
            })
            .log("Exception handler completed, response body: ${body}")
            .end();

        // Exception handler for SIM API test route
        // NOTE: Must be defined before any from() routes
        onException(Exception.class)
            .onWhen(exchange -> {
                String routeId = exchange.getFromRouteId();
                return routeId != null && routeId.contains("testSimApi");
            })
            .handled(true)
            .process(exchange -> {
                Exception exception = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
                if (exception == null) {
                    exception = exchange.getIn().getHeader(Exchange.EXCEPTION_CAUGHT, Exception.class);
                }
                
                String errorMessage = "SIM API call failed";
                int httpStatusCode = 500;
                
                if (exception != null) {
                    errorMessage = exception.getMessage();
                    if (errorMessage == null || errorMessage.isEmpty()) {
                        errorMessage = exception.getClass().getSimpleName();
                    }
                    
                    // Handle HTTP operation failures specifically
                    if (exception instanceof org.apache.camel.http.base.HttpOperationFailedException) {
                        org.apache.camel.http.base.HttpOperationFailedException httpEx = 
                            (org.apache.camel.http.base.HttpOperationFailedException) exception;
                        httpStatusCode = httpEx.getStatusCode();
                        errorMessage = String.format("HTTP %d: %s", httpEx.getStatusCode(), httpEx.getStatusText());
                        if (httpEx.getResponseBody() != null && !httpEx.getResponseBody().isEmpty()) {
                            errorMessage += " - " + httpEx.getResponseBody();
                        }
                    } else if (exception.getCause() != null) {
                        String causeMessage = exception.getCause().getMessage();
                        if (causeMessage != null && !causeMessage.isEmpty()) {
                            errorMessage += " (Caused by: " + causeMessage + ")";
                        }
                    }
                    
                    log.error("SIM API test failed: {}", errorMessage, exception);
                }
                
                // Build error response
                Map<String, Object> errorResponse = new HashMap<>();
                errorResponse.put("status", httpStatusCode);
                errorResponse.put("error", errorMessage);
                errorResponse.put("details", new HashMap<>());
                errorResponse.put("camelError", errorMessage);
                
                exchange.getIn().setBody(errorResponse);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
                exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, httpStatusCode);
            })
            .marshal().json()
            .convertBodyTo(String.class)
            .end();

        // Health check endpoint
        rest("/health")
            .get()
                .description("Health check endpoint")
                .produces("application/json")
                .to("direct:healthCheck");

        // Root endpoint (at /camel/)
        rest("/")
            .get()
                .description("Root endpoint")
                .produces("application/json")
                .to("direct:rootEndpoint");

        // Main workflow execution endpoint
        rest("/workflow")
            .post("/execute")
                .description("Execute a workflow")
                .consumes("application/json")
                .produces("application/json")
                .type(WorkflowExecutionRequest.class)
                .outType(WorkflowExecutionResponse.class)
                .to("direct:executeWorkflow");

        // OAuth test endpoint
        rest("/oauth")
            .post("/test")
                .description("Test OAuth token generation")
                .consumes("application/json")
                .produces("application/json")
                .bindingMode(RestBindingMode.json)
                .to("direct:testOAuth");

        // SIM API test endpoint
        rest("/sim-api")
            .post("/test")
                .description("Test SIM API call with supplier ID")
                .consumes("application/json")
                .produces("application/json")
                .to("direct:testSimApi");

        // Transformation test endpoint
        rest("/transformation")
            .post("/test")
                .description("Test transformation with sample data")
                .consumes("application/json")
                .produces("application/json")
                .bindingMode(RestBindingMode.json)
                .to("direct:testTransformation");

        // Health check route
        from("direct:healthCheck")
            .description("Health check route")
            .setBody(constant("{\"status\":\"UP\",\"service\":\"Camel Workflow Service\"}"))
            .setHeader("Content-Type", constant("application/json"));

        // Root endpoint route
        from("direct:rootEndpoint")
            .description("Root endpoint route")
            .setBody(constant("{\"message\":\"Camel Workflow Service is running\",\"endpoints\":{\"health\":\"/camel/health\",\"execute\":\"/camel/workflow/execute\"}}"))
            .setHeader("Content-Type", constant("application/json"));

        // OAuth 2.0 Token Generation Route
        from("direct:generateOAuthToken")
            .description("Generate OAuth 2.0 access token for Coupa")
            .log("Generating OAuth token for Coupa")
            .setHeader("Content-Type", constant("application/x-www-form-urlencoded"))
            .setHeader("CamelHttpMethod", constant("POST"))
            .process(exchange -> {
                // Get request from exchange property (preserved from main route)
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request == null) {
                    // Fallback to body if not in property
                    request = exchange.getIn().getBody(WorkflowExecutionRequest.class);
                }
                if (request == null) {
                    throw new RuntimeException("WorkflowExecutionRequest not found in exchange properties");
                }
                
                OAuthConfig oauthConfig = request.getOauthConfig();
                if (oauthConfig == null) {
                    throw new RuntimeException("OAuth configuration is required but not provided. OAuth is optional - use REST API source or Mock API if you don't need OAuth authentication.");
                }
                
                // Build form data for OAuth token request
                String formData = String.format(
                    "grant_type=%s&client_id=%s&client_secret=%s&scope=%s",
                    oauthConfig.getGrantType(),
                    oauthConfig.getClientId(),
                    oauthConfig.getClientSecret(),
                    oauthConfig.getScope()
                );
                
                exchange.getIn().setBody(formData);
                exchange.getIn().setHeader("CamelHttpUri", oauthConfig.getAccessTokenUrl());
            })
            .toD("${header.CamelHttpUri}")
            .log("OAuth token received: ${body}")
            .unmarshal().json()
            .process(exchange -> {
                // Store access token in exchange property for use in subsequent routes
                Map<String, Object> tokenResponse = exchange.getIn().getBody(Map.class);
                if (tokenResponse != null && tokenResponse.containsKey("access_token")) {
                    String accessToken = tokenResponse.get("access_token").toString();
                    exchange.setProperty("accessToken", accessToken);
                    // Preserve the token response in the body for testOAuth route
                    exchange.setProperty("tokenResponse", tokenResponse);
                } else {
                    throw new RuntimeException("Failed to get access token from OAuth response");
                }
                // Ensure body is still the token response Map
                exchange.getIn().setBody(tokenResponse);
            });

        // OAuth Test Route
        from("direct:testOAuth")
            .description("Test OAuth token generation")
            .log("Testing OAuth token generation")
            .process(exchange -> {
                // Get OAuth config from request body
                Map<String, Object> requestBody = exchange.getIn().getBody(Map.class);
                Map<String, Object> oauthConfigMap = (Map<String, Object>) requestBody.get("oauthConfig");
                
                if (oauthConfigMap == null) {
                    throw new RuntimeException("OAuth config is required");
                }
                
                // Create a mock WorkflowExecutionRequest for OAuth testing
                WorkflowExecutionRequest testRequest = new WorkflowExecutionRequest();
                OAuthConfig oauthConfig = new OAuthConfig();
                oauthConfig.setGrantType((String) oauthConfigMap.get("grantType"));
                oauthConfig.setClientId((String) oauthConfigMap.get("clientId"));
                oauthConfig.setClientSecret((String) oauthConfigMap.get("clientSecret"));
                oauthConfig.setAccessTokenUrl((String) oauthConfigMap.get("accessTokenUrl"));
                oauthConfig.setInstanceUrl((String) oauthConfigMap.get("instanceUrl"));
                oauthConfig.setScope((String) oauthConfigMap.get("scope"));
                
                testRequest.setOauthConfig(oauthConfig);
                exchange.setProperty("request", testRequest);
            })
            .to("direct:generateOAuthToken")
            .process(exchange -> {
                // Get token response from body or property
                Map<String, Object> tokenResponse = exchange.getIn().getBody(Map.class);
                if (tokenResponse == null) {
                    tokenResponse = exchange.getProperty("tokenResponse", Map.class);
                }
                
                // Get token from exchange property or token response
                String accessToken = exchange.getProperty("accessToken", String.class);
                if (accessToken == null && tokenResponse != null) {
                    accessToken = tokenResponse.get("access_token") != null ? 
                        tokenResponse.get("access_token").toString() : null;
                }
                
                if (accessToken == null) {
                    throw new RuntimeException("Failed to generate OAuth token");
                }
                
                // Build response
                Map<String, Object> response = new HashMap<>();
                response.put("token", accessToken);
                response.put("tokenType", tokenResponse != null && tokenResponse.containsKey("token_type") ? 
                    tokenResponse.get("token_type").toString() : "bearer");
                response.put("expiresIn", tokenResponse != null && tokenResponse.containsKey("expires_in") ? 
                    (tokenResponse.get("expires_in") instanceof Number ? 
                        ((Number) tokenResponse.get("expires_in")).intValue() : 
                        Integer.parseInt(tokenResponse.get("expires_in").toString())) : 3600);
                
                exchange.getIn().setBody(response);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
                log.info("OAuth test response built: token={}, tokenType={}, expiresIn={}", 
                    accessToken.substring(0, Math.min(20, accessToken.length())) + "...",
                    response.get("tokenType"),
                    response.get("expiresIn"));
            })
            .log("OAuth token test - response body before marshal: ${body}")
            .marshal().json()
            .convertBodyTo(String.class) // Convert to String to avoid stream consumption issues
            .log("OAuth token test - response body after marshal: ${body}")
            .setHeader(Exchange.CONTENT_TYPE, constant("application/json"))
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200))
            .log("OAuth token test completed successfully");

        // SIM API Test Route
        from("direct:testSimApi")
            .description("Test SIM API call with OAuth token and supplier ID")
            .routeId("testSimApi")
            .log("Testing SIM API call")
            .process(exchange -> {
                // Get OAuth config and supplier ID from request body
                Map<String, Object> requestBody = exchange.getIn().getBody(Map.class);
                Map<String, Object> oauthConfigMap = (Map<String, Object>) requestBody.get("oauthConfig");
                String supplierId = (String) requestBody.get("supplierId");
                
                if (oauthConfigMap == null) {
                    throw new RuntimeException("OAuth config is required");
                }
                // Supplier ID is optional - if not provided, will fetch all supplier data
                
                log.info("SIM API test - supplierId: {}", supplierId != null ? supplierId : "none (fetching all)");
                
                // Create a mock WorkflowExecutionRequest for SIM API testing
                WorkflowExecutionRequest testRequest = new WorkflowExecutionRequest();
                OAuthConfig oauthConfig = new OAuthConfig();
                oauthConfig.setGrantType((String) oauthConfigMap.get("grantType"));
                oauthConfig.setClientId((String) oauthConfigMap.get("clientId"));
                oauthConfig.setClientSecret((String) oauthConfigMap.get("clientSecret"));
                oauthConfig.setAccessTokenUrl((String) oauthConfigMap.get("accessTokenUrl"));
                oauthConfig.setInstanceUrl((String) oauthConfigMap.get("instanceUrl"));
                oauthConfig.setScope((String) oauthConfigMap.get("scope"));
                
                testRequest.setOauthConfig(oauthConfig);
                // Don't set supplierId in request or property if it's null/empty - this allows fetching all suppliers
                if (supplierId != null && !supplierId.trim().isEmpty()) {
                    testRequest.setSupplierId(supplierId);
                    exchange.setProperty("supplierId", supplierId);
                } else {
                    // Explicitly set to null to indicate we want to fetch all
                    exchange.setProperty("supplierId", null);
                }
                exchange.setProperty("request", testRequest);
            })
            // Step 1: Generate OAuth Token
            .to("direct:generateOAuthToken")
            // Step 2: Call SIM API - don't set supplierId header if it's null
            .process(exchange -> {
                String supplierId = exchange.getProperty("supplierId", String.class);
                if (supplierId != null && !supplierId.trim().isEmpty()) {
                    exchange.getIn().setHeader("supplierId", supplierId);
                }
                // If null, don't set header - callSimApi will handle it correctly
            })
            .to("direct:callSimApi")
            .process(exchange -> {
                // Handle response body - can be a Map (single supplier) or List (all suppliers)
                Object body = exchange.getIn().getBody();
                
                if (!(body instanceof Map) && !(body instanceof List)) {
                    // For InputStreamCache or other types, convert to string first then parse
                    try {
                        String bodyStr = exchange.getIn().getBody(String.class);
                        if (bodyStr != null && !bodyStr.isEmpty()) {
                            ObjectMapper mapper = new ObjectMapper();
                            // Try to parse as array first, then as object
                            if (bodyStr.trim().startsWith("[")) {
                                body = mapper.readValue(bodyStr, 
                                    mapper.getTypeFactory().constructCollectionType(List.class, Map.class));
                                log.info("SIM API test - parsed as array of {} suppliers", ((List<?>) body).size());
                            } else {
                                body = mapper.readValue(bodyStr, Map.class);
                                log.info("SIM API test - parsed as single supplier object");
                            }
                            exchange.getIn().setBody(body);
                        } else {
                            log.warn("SIM API response body is empty");
                            exchange.getIn().setBody(new HashMap<>());
                            return;
                        }
                    } catch (Exception e) {
                        log.error("Failed to parse SIM API response: {}", e.getMessage(), e);
                        Map<String, Object> errorData = new HashMap<>();
                        errorData.put("error", "Failed to parse response: " + e.getMessage());
                        errorData.put("raw", body != null ? body.toString() : "null");
                        exchange.getIn().setBody(errorData);
                        return;
                    }
                }
                
                // Apply transformations if transformation rules are available
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request != null && request.getTransformationRules() != null && !request.getTransformationRules().isEmpty()) {
                    log.info("SIM API test - applying transformations");
                    // Use transformData route to apply transformations
                    exchange.setProperty("transformedData", exchange.getIn().getBody());
                } else {
                    log.info("SIM API test - no transformation rules, returning raw data");
                }
            })
            // Apply transformations if available
            .choice()
                .when(exchange -> {
                    WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                    return request != null && request.getTransformationRules() != null && !request.getTransformationRules().isEmpty();
                })
                    .to("direct:transformData")
                .end()
            .process(exchange -> {
                // Get the transformed or raw data
                Object supplierData = exchange.getIn().getBody();
                
                if (supplierData instanceof List) {
                    log.info("SIM API test - returning array of {} suppliers", ((List<?>) supplierData).size());
                } else if (supplierData instanceof Map) {
                    log.info("SIM API test - returning single supplier object");
                }
                
                // Build response - preserve the structure (array or object)
                Map<String, Object> response = new HashMap<>();
                response.put("supplierData", supplierData);
                
                exchange.getIn().setBody(response);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
            })
            .log("SIM API test - response body before marshal: ${body}")
            .marshal().json(JsonLibrary.Jackson) // Use Jackson for proper JSON serialization
            .convertBodyTo(String.class) // Convert to String to avoid stream consumption issues
            .log("SIM API test - response body after marshal: ${body}")
            .setHeader(Exchange.CONTENT_TYPE, constant("application/json"))
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200))
            .log("SIM API test completed successfully");

        // Transformation Test Route
        from("direct:testTransformation")
            .description("Test transformation with sample data")
            .log("Testing transformation")
            .process(exchange -> {
                @SuppressWarnings("unchecked")
                Map<String, Object> request = exchange.getIn().getBody(Map.class);
                
                Map<String, Object> sourceData = (Map<String, Object>) request.get("sourceData");
                Map<String, Object> fieldMapping = (Map<String, Object>) request.get("fieldMapping");
                
                if (sourceData == null || fieldMapping == null) {
                    Map<String, Object> error = new HashMap<>();
                    error.put("error", "sourceData and fieldMapping are required");
                    exchange.getIn().setBody(error);
                    exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 400);
                    return;
                }
                
                // Get transformation service from Spring context
                com.workflow.camel.service.CamelTransformationService transformationService = null;
                try {
                    transformationService = exchange.getContext()
                        .getRegistry()
                        .lookupByNameAndType("camelTransformationService", 
                            com.workflow.camel.service.CamelTransformationService.class);
                } catch (Exception e) {
                    log.debug("Could not find transformation service in registry: {}", e.getMessage());
                }
                
                if (transformationService == null) {
                    // Create service if not in registry (fallback)
                    transformationService = new com.workflow.camel.service.CamelTransformationService(exchange.getContext());
                }
                
                // Apply transformation
                String targetField = (String) fieldMapping.get("targetField");
                String sourceField = (String) fieldMapping.get("sourceField");
                String transformationType = (String) fieldMapping.get("transformationType");
                @SuppressWarnings("unchecked")
                Map<String, Object> transformationConfig = (Map<String, Object>) fieldMapping.get("transformationConfig");
                Object defaultValue = fieldMapping.get("defaultValue");
                
                Object sourceValue = null;
                if (sourceField != null && !sourceField.isEmpty()) {
                    sourceValue = getValueByPathHelper(sourceData, sourceField);
                }
                
                Object transformedValue = transformationService.applyTransformation(
                    sourceValue,
                    transformationType,
                    transformationConfig,
                    sourceData
                );
                
                if (transformedValue == null && defaultValue != null) {
                    transformedValue = defaultValue;
                }
                
                // Build response
                Map<String, Object> response = new HashMap<>();
                response.put("sourceValue", sourceValue);
                response.put("transformedValue", transformedValue);
                response.put("targetField", targetField);
                response.put("transformationType", transformationType);
                
                exchange.getIn().setBody(response);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
            })
            .marshal().json()
            .log("Transformation test completed");

        // Helper method for getValueByPath (used in transformation test)
        // Note: This is a static helper that will be called from the processor
        // Mock API Source Call Route
        from("direct:callMockApiSource")
            .description("Call Mock API source to fetch data (invoices, purchase orders, requisitions, suppliers)")
            .log("Calling Mock API source")
            .process(exchange -> {
                // Get request from exchange property
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request == null) {
                    throw new RuntimeException("WorkflowExecutionRequest not found in exchange properties");
                }
                
                Map<String, Object> mockApiSourceConfig = request.getMockApiSourceConfig();
                if (mockApiSourceConfig == null) {
                    throw new RuntimeException("Mock API source configuration not found");
                }
                
                String apiPath = (String) mockApiSourceConfig.get("apiPath");
                String baseUrl = (String) mockApiSourceConfig.get("baseUrl");
                String recordId = (String) mockApiSourceConfig.get("recordId");
                Boolean useQueryParams = (Boolean) mockApiSourceConfig.getOrDefault("useQueryParams", true);
                List<Map<String, String>> queryParams = (List<Map<String, String>>) mockApiSourceConfig.get("queryParams");
                List<String> paramsToRemove = (List<String>) mockApiSourceConfig.get("paramsToRemove");
                
                if (apiPath == null || apiPath.isEmpty()) {
                    throw new RuntimeException("Mock API source path is required (e.g., /api/v1/invoices, /api/v1/purchase-orders)");
                }
                
                // Build URL - combine baseUrl with apiPath
                // If baseUrl is provided, use it; otherwise default to localhost:8080/camel
                if (baseUrl == null || baseUrl.isEmpty()) {
                    baseUrl = "http://localhost:8080/camel";
                }
                
                // Normalize baseUrl - remove trailing slash
                if (baseUrl.endsWith("/")) {
                    baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
                }
                
                // Normalize apiPath - ensure it starts with /
                if (!apiPath.startsWith("/")) {
                    apiPath = "/" + apiPath;
                }
                
                // Combine baseUrl and apiPath
                String url = baseUrl + apiPath;
                
                // Add record ID to path if provided
                if (recordId != null && !recordId.trim().isEmpty()) {
                    url = url + "/" + recordId;
                }
                
                // Add query parameters if enabled and provided
                if (useQueryParams && queryParams != null && !queryParams.isEmpty()) {
                    StringBuilder queryString = new StringBuilder();
                    for (Map<String, String> param : queryParams) {
                        String key = param.get("key");
                        String value = param.get("value");
                        if (key != null && value != null && !key.isEmpty() && !value.isEmpty()) {
                            // Skip parameters that should be removed
                            if (paramsToRemove != null && paramsToRemove.contains(key)) {
                                continue;
                            }
                            if (queryString.length() > 0) {
                                queryString.append("&");
                            }
                            queryString.append(key).append("=").append(value);
                        }
                    }
                    if (queryString.length() > 0) {
                        url = url + "?" + queryString.toString();
                    }
                }
                
                // Set HTTP method to GET
                exchange.getIn().setHeader(Exchange.HTTP_METHOD, "GET");
                exchange.getIn().setHeader("Accept", "application/json");
                
                // Set URL
                exchange.getIn().setHeader("CamelHttpUri", url);
                
                log.info("Mock API source - GET {}", url);
            })
            .toD("${header.CamelHttpUri}")
            .log("Mock API source response received - status: ${header.CamelHttpResponseCode}")
            .process(exchange -> {
                // Check HTTP status code
                Integer statusCode = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
                if (statusCode == null || statusCode < 200 || statusCode >= 300) {
                    String errorBody = exchange.getIn().getBody(String.class);
                    log.error("Mock API source call failed with status {}: {}", statusCode, errorBody);
                    throw new RuntimeException("Mock API source call failed with status " + statusCode + ": " + errorBody);
                }
                
                // Parse response body
                Object body = exchange.getIn().getBody();
                log.debug("Mock API source response body type: {}", body != null ? body.getClass().getName() : "null");
                
                // If body is a string, try to parse as JSON
                if (body instanceof String) {
                    try {
                        ObjectMapper mapper = new ObjectMapper();
                        body = mapper.readValue((String) body, Object.class);
                        exchange.getIn().setBody(body);
                    } catch (Exception e) {
                        log.warn("Failed to parse Mock API source response as JSON, using as string: {}", e.getMessage());
                    }
                }
                
                log.info("Mock API source call completed successfully");
            })
            .end();

        // REST API Source Call Route
        from("direct:callRestApiSource")
            .description("Call REST API source to fetch data")
            .log("Calling REST API source")
            .process(exchange -> {
                // Get request from exchange property
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request == null) {
                    throw new RuntimeException("WorkflowExecutionRequest not found in exchange properties");
                }
                
                Map<String, Object> restApiSourceConfig = request.getRestApiSourceConfig();
                if (restApiSourceConfig == null) {
                    throw new RuntimeException("REST API source configuration not found");
                }
                
                String url = (String) restApiSourceConfig.get("url");
                String method = (String) restApiSourceConfig.getOrDefault("method", "GET");
                Map<String, String> headers = (Map<String, String>) restApiSourceConfig.get("headers");
                
                if (url == null || url.isEmpty()) {
                    throw new RuntimeException("REST API source URL is required");
                }
                
                // Set HTTP method
                exchange.getIn().setHeader(Exchange.HTTP_METHOD, method);
                
                // Set headers
                if (headers != null && !headers.isEmpty()) {
                    for (Map.Entry<String, String> header : headers.entrySet()) {
                        exchange.getIn().setHeader(header.getKey(), header.getValue());
                    }
                } else {
                    // Default headers
                    exchange.getIn().setHeader("Accept", "application/json");
                }
                
                // Set URL
                exchange.getIn().setHeader("CamelHttpUri", url);
                
                log.info("REST API source - {} {}", method, url);
            })
            .toD("${header.CamelHttpUri}")
            .log("REST API source response received - status: ${header.CamelHttpResponseCode}")
            .process(exchange -> {
                // Check HTTP status code
                Integer statusCode = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
                if (statusCode == null || statusCode < 200 || statusCode >= 300) {
                    String errorBody = exchange.getIn().getBody(String.class);
                    log.error("REST API source call failed with status {}: {}", statusCode, errorBody);
                    throw new RuntimeException("REST API source call failed with status " + statusCode + ": " + errorBody);
                }
                
                // Parse response body
                Object body = exchange.getIn().getBody();
                log.debug("REST API source response body type: {}", body != null ? body.getClass().getName() : "null");
                
                // If body is a string, try to parse as JSON
                if (body instanceof String) {
                    try {
                        ObjectMapper mapper = new ObjectMapper();
                        body = mapper.readValue((String) body, Object.class);
                        exchange.getIn().setBody(body);
                    } catch (Exception e) {
                        log.warn("Failed to parse REST API source response as JSON, using as string: {}", e.getMessage());
                    }
                }
                
                log.info("REST API source call completed successfully");
            })
            .end();

        // SIM API Call Route
        from("direct:callSimApi")
            .description("Call Coupa SIM API to fetch supplier data")
            .log("Calling SIM API")
            .setHeader("Authorization", simple("Bearer ${exchangeProperty.accessToken}"))
            .setHeader("Accept", constant("application/json"))
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .process(exchange -> {
                // Get request from exchange property (preserved from main route)
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request == null) {
                    throw new RuntimeException("WorkflowExecutionRequest not found in exchange properties");
                }
                OAuthConfig oauthConfig = request.getOauthConfig();
                if (oauthConfig == null) {
                    throw new RuntimeException("OAuth configuration is required for SIM API calls");
                }
                String instanceUrl = oauthConfig.getInstanceUrl();
                String supplierId = exchange.getIn().getHeader("supplierId", String.class);
                if (supplierId == null) {
                    supplierId = request.getSupplierId();
                }
                // Build URL conditionally - include supplier ID only if provided
                String apiUrl;
                if (supplierId != null && !supplierId.trim().isEmpty()) {
                    // Single supplier endpoint
                    apiUrl = String.format("%s/api/supplier_information/%s", instanceUrl, supplierId);
                    log.info("SIM API - Fetching single supplier: {}", supplierId);
                } else {
                    // List endpoint - no query parameters
                    apiUrl = String.format("%s/api/supplier_information", instanceUrl);
                    log.info("SIM API - Fetching all suppliers (no supplier ID provided)");
                }
                log.info("SIM API URL: {}", apiUrl);
                exchange.getIn().setHeader("CamelHttpUri", apiUrl);
            })
            .toD("${header.CamelHttpUri}")
            .log("SIM API response received - status: ${header.CamelHttpResponseCode}")
            .process(exchange -> {
                // Check HTTP status code
                Integer statusCode = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
                if (statusCode != null && statusCode >= 400) {
                    String responseBody = exchange.getIn().getBody(String.class);
                    log.error("SIM API returned error status {}: {}", statusCode, responseBody);
                    throw new RuntimeException(String.format("HTTP %d: %s", statusCode, responseBody != null ? responseBody : "Unknown error"));
                }
            })
            .process(exchange -> {
                // Parse JSON response - handle both arrays and objects
                String bodyStr = exchange.getIn().getBody(String.class);
                if (bodyStr != null && !bodyStr.trim().isEmpty()) {
                    try {
                        ObjectMapper mapper = new ObjectMapper();
                        // Check if response is an array or object
                        String trimmed = bodyStr.trim();
                        if (trimmed.startsWith("[")) {
                            // Array response - parse as List
                            List<Map<String, Object>> arrayData = mapper.readValue(bodyStr, 
                                mapper.getTypeFactory().constructCollectionType(List.class, Map.class));
                            exchange.getIn().setBody(arrayData);
                            log.info("SIM API - Parsed array response with {} suppliers", arrayData.size());
                        } else {
                            // Object response - parse as Map
                            Map<String, Object> objectData = mapper.readValue(bodyStr, Map.class);
                            exchange.getIn().setBody(objectData);
                            log.info("SIM API - Parsed object response");
                        }
                    } catch (Exception e) {
                        log.error("Failed to parse SIM API JSON response: {}", e.getMessage(), e);
                        throw new RuntimeException("Failed to parse SIM API response: " + e.getMessage(), e);
                    }
                } else {
                    log.warn("SIM API response body is empty");
                    exchange.getIn().setBody(new HashMap<>());
                }
            });

        // Data Transformation Route
        from("direct:transformData")
            .description("Transform supplier data to target schema fields only")
            .log("Transforming supplier data using field mappings")
            .process(exchange -> {
                // Get request from exchange property
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                
                // Check if body is an array (when fetching all suppliers)
                Object body = exchange.getIn().getBody();
                if (body instanceof List) {
                    // Handle array of suppliers - transform each one
                    List<Map<String, Object>> suppliers = (List<Map<String, Object>>) body;
                    List<Map<String, Object>> transformedSuppliers = new ArrayList<>();
                    
                    log.info("Transforming array of {} suppliers", suppliers.size());
                    
                    for (Map<String, Object> supplier : suppliers) {
                        // Set individual supplier as body for transformation
                        exchange.getIn().setBody(supplier);
                        
                        // Apply transformation
                        TransformationProcessor processor = new TransformationProcessor(camelTransformationService);
                        processor.process(exchange);
                        
                        // Get transformed result
                        Map<String, Object> transformed = exchange.getIn().getBody(Map.class);
                        transformedSuppliers.add(transformed);
                    }
                    
                    // Set the array of transformed suppliers as the final body
                    exchange.getIn().setBody(transformedSuppliers);
                    log.info("Transformation completed for {} suppliers", transformedSuppliers.size());
                } else {
                    // Single supplier - transform normally
                    TransformationProcessor processor = new TransformationProcessor(camelTransformationService);
                    processor.process(exchange);
                }
            })
            .log("Data transformation completed - output contains only mapped target fields");

        // CSV Output Generation Route
        from("direct:generateCsv")
            .description("Generate CSV output from transformed data")
            .log("Generating CSV output from transformed target fields only")
            .process(exchange -> {
                Map<String, Object> data = exchange.getIn().getBody(Map.class);
                List<Map<String, Object>> records = new ArrayList<>();
                
                // Only include transformed data (which contains only mapped target fields)
                if (data != null && !data.isEmpty()) {
                    // Filter to ensure only target fields are included (data should already be filtered by transformation)
                    Map<String, Object> filteredData = new HashMap<>(data);
                    records.add(filteredData);
                    log.debug("CSV will contain {} target fields: {}", filteredData.size(), filteredData.keySet());
                } else {
                    log.warn("No transformed data available for CSV output. Ensure transformation mappings are configured.");
                }
                
                exchange.getIn().setBody(records);
            })
            .marshal().csv()
            .log("CSV generated with mapped target fields only");

        // XML/XSD Output Generation Route
        from("direct:generateXml")
            .description("Generate XML/XSD output from transformed data")
            .log("Generating XML output")
            .process(exchange -> {
                Map<String, Object> data = exchange.getIn().getBody(Map.class);
                // Convert to XML format
                exchange.getIn().setBody(data);
            })
            .marshal().jacksonXml()
            .log("XML generated: ${body}");

        // JSON Output Generation Route
        from("direct:generateJson")
            .description("Generate JSON output from transformed data")
            .log("Generating JSON output")
            .process(exchange -> {
                Object data = exchange.getIn().getBody();
                // Data is already in Map format, just marshal to JSON
                exchange.getIn().setBody(data);
            })
            .marshal().json(JsonLibrary.Jackson)
            .log("JSON generated: ${body}");

        // IDocs Output Generation Route
        from("direct:generateIdocs")
            .description("Generate SAP IDocs output from transformed data")
            .log("Generating IDocs output")
            .process(exchange -> {
                Map<String, Object> data = exchange.getIn().getBody(Map.class);
                // Convert to XML format for IDocs (IDocs is XML-based)
                exchange.getIn().setBody(data);
            })
            .marshal().jacksonXml()
            .log("IDocs generated: ${body}");

        // Main Workflow Execution Route
        from("direct:executeWorkflow")
            .description("Execute complete workflow: OAuth -> SIM API -> Transform -> Output OR REST API Source -> Transform -> Output")
            .log("Starting workflow execution")
            .process(exchange -> {
                try {
                    log.info("Processing workflow execution request, body type: {}", 
                        exchange.getIn().getBody() != null ? exchange.getIn().getBody().getClass().getName() : "null");
                    WorkflowExecutionRequest request = exchange.getIn().getBody(WorkflowExecutionRequest.class);
                    if (request == null) {
                        log.error("WorkflowExecutionRequest is null in exchange body");
                        throw new RuntimeException("WorkflowExecutionRequest is null");
                    }
                    exchange.setProperty("request", request);
                    exchange.setProperty("supplierId", request.getSupplierId());
                    exchange.setProperty("outputFormat", request.getOutputFormat());
                    log.info("Workflow execution request received: workflowId={}, supplierId={}, outputFormat={}, hasRestApiSource={}, hasMockApi={}, hasOAuth={}", 
                        request.getWorkflowId(), request.getSupplierId(), request.getOutputFormat(),
                        request.getRestApiSourceConfig() != null, 
                        request.getMockApiSourceConfig() != null,
                        request.getOauthConfig() != null);
                    if (request.getMockApiSourceConfig() != null) {
                        log.info("Mock API config found: {}", request.getMockApiSourceConfig());
                    }
                } catch (Exception e) {
                    log.error("Error processing workflow request: {}", e.getMessage(), e);
                    throw e;
                }
            })
            .process(exchange -> {
                // Check if REST API source, Mock API, or OAuth is configured
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                boolean hasRestApiSource = request != null && request.getRestApiSourceConfig() != null;
                boolean hasMockApi = request != null && request.getMockApiSourceConfig() != null;
                boolean hasOAuth = request != null && request.getOauthConfig() != null;
                
                // Set as string properties for better compatibility with Camel simple expressions
                exchange.setProperty("hasRestApiSource", hasRestApiSource ? "true" : "false");
                exchange.setProperty("hasMockApi", hasMockApi ? "true" : "false");
                exchange.setProperty("hasOAuth", hasOAuth ? "true" : "false");
                
                // Also set the source type to determine which route to take
                String sourceType = "none";
                if (hasRestApiSource) {
                    sourceType = "rest-api";
                } else if (hasMockApi) {
                    sourceType = "mock-api";
                } else if (hasOAuth) {
                    sourceType = "oauth";
                }
                exchange.setProperty("sourceType", sourceType);
                
                log.info("Workflow execution - hasRestApiSource: {}, hasMockApi: {}, hasOAuth: {}, sourceType: {}", 
                    hasRestApiSource, hasMockApi, hasOAuth, sourceType);
            })
            .choice()
                // Priority 1: If REST API source is configured, use it
                .when(simple("${exchangeProperty.sourceType} == 'rest-api'"))
                    .log("Using REST API source for data fetching")
                    .to("direct:callRestApiSource")
                // Priority 2: If Mock API is configured, use it (no OAuth required)
                .when(simple("${exchangeProperty.sourceType} == 'mock-api'"))
                    .log("Using Mock API source for data fetching (no OAuth required)")
                    .to("direct:callMockApiSource")
                // Priority 3: If OAuth is configured, use OAuth + SIM API (Coupa workflow)
                .when(simple("${exchangeProperty.sourceType} == 'oauth'"))
                    .log("Using OAuth + SIM API for data fetching")
                    // Step 1: Generate OAuth Token
                    .to("direct:generateOAuthToken")
                    // Step 2: Call SIM API
                    .setHeader("supplierId", simple("${exchangeProperty.supplierId}"))
                    .to("direct:callSimApi")
                // Otherwise, no source configured - throw error
                .otherwise()
                    .process(exchange -> {
                        WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                        String sourceType = exchange.getProperty("sourceType", String.class);
                        log.error("No data source configured. sourceType: {}, hasRestApiSource: {}, hasMockApi: {}, hasOAuth: {}", 
                            sourceType,
                            request != null && request.getRestApiSourceConfig() != null,
                            request != null && request.getMockApiSourceConfig() != null,
                            request != null && request.getOauthConfig() != null);
                        throw new RuntimeException("No data source configured. Please configure either: 1) REST API source, 2) Mock API (invoices/purchase orders/requisitions), or 3) OAuth + SIM API");
                    })
            .end()
            // Step 3: Transform Data
            .to("direct:transformData")
            // Step 4: Generate outputs based on request
            .process(exchange -> {
                String outputFormat = exchange.getProperty("outputFormat", String.class);
                log.info("Generating output with format: {}", outputFormat);
                // Store transformed data before generating output
                Object transformedData = exchange.getIn().getBody();
                exchange.setProperty("transformedData", transformedData);
            })
            .choice()
                .when(simple("${exchangeProperty.outputFormat} == 'csv'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateCsv")
                .when(simple("${exchangeProperty.outputFormat} == 'xml'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateXml")
                .when(simple("${exchangeProperty.outputFormat} == 'json'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateJson")
                .when(simple("${exchangeProperty.outputFormat} == 'idocs'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateIdocs")
                .when(simple("${exchangeProperty.outputFormat} == 'csv-xml' || ${exchangeProperty.outputFormat} == 'both'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateCsv")
                    .process(exchange -> {
                        String csvOutput = exchange.getIn().getBody(String.class);
                        exchange.setProperty("csvOutput", csvOutput);
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateXml")
                    .process(exchange -> {
                        String xmlOutput = exchange.getIn().getBody(String.class);
                        String csvOutput = exchange.getProperty("csvOutput", String.class);
                        Map<String, Object> combined = new HashMap<>();
                        combined.put("csv", csvOutput);
                        combined.put("xml", xmlOutput);
                        exchange.getIn().setBody(combined);
                    })
                .when(simple("${exchangeProperty.outputFormat} == 'csv-json'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateCsv")
                    .process(exchange -> {
                        String csvOutput = exchange.getIn().getBody(String.class);
                        exchange.setProperty("csvOutput", csvOutput);
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateJson")
                    .process(exchange -> {
                        String jsonOutput = exchange.getIn().getBody(String.class);
                        String csvOutput = exchange.getProperty("csvOutput", String.class);
                        Map<String, Object> combined = new HashMap<>();
                        combined.put("csv", csvOutput);
                        combined.put("json", jsonOutput);
                        exchange.getIn().setBody(combined);
                    })
                .when(simple("${exchangeProperty.outputFormat} == 'xml-json'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateXml")
                    .process(exchange -> {
                        String xmlOutput = exchange.getIn().getBody(String.class);
                        exchange.setProperty("xmlOutput", xmlOutput);
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateJson")
                    .process(exchange -> {
                        String jsonOutput = exchange.getIn().getBody(String.class);
                        String xmlOutput = exchange.getProperty("xmlOutput", String.class);
                        Map<String, Object> combined = new HashMap<>();
                        combined.put("xml", xmlOutput);
                        combined.put("json", jsonOutput);
                        exchange.getIn().setBody(combined);
                    })
                .when(simple("${exchangeProperty.outputFormat} == 'all'"))
                    .process(exchange -> {
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateCsv")
                    .process(exchange -> {
                        String csvOutput = exchange.getIn().getBody(String.class);
                        exchange.setProperty("csvOutput", csvOutput);
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateXml")
                    .process(exchange -> {
                        String xmlOutput = exchange.getIn().getBody(String.class);
                        exchange.setProperty("xmlOutput", xmlOutput);
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateJson")
                    .process(exchange -> {
                        String jsonOutput = exchange.getIn().getBody(String.class);
                        exchange.setProperty("jsonOutput", jsonOutput);
                        exchange.getIn().setBody(exchange.getProperty("transformedData"));
                    })
                    .to("direct:generateIdocs")
                    .process(exchange -> {
                        String idocsOutput = exchange.getIn().getBody(String.class);
                        String csvOutput = exchange.getProperty("csvOutput", String.class);
                        String xmlOutput = exchange.getProperty("xmlOutput", String.class);
                        String jsonOutput = exchange.getProperty("jsonOutput", String.class);
                        Map<String, Object> combined = new HashMap<>();
                        combined.put("csv", csvOutput);
                        combined.put("xml", xmlOutput);
                        combined.put("json", jsonOutput);
                        combined.put("idocs", idocsOutput);
                        exchange.getIn().setBody(combined);
                    })
            .end()
            // Step 5: Send to REST API if configured
            .process(exchange -> {
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request != null && request.getRestApiConfig() != null) {
                    // Store REST API config in exchange property for later use
                    exchange.setProperty("restApiConfig", request.getRestApiConfig());
                    exchange.setProperty("shouldSendToRestApi", true);
                } else {
                    exchange.setProperty("shouldSendToRestApi", false);
                }
            })
            .choice()
                .when(simple("${exchangeProperty.shouldSendToRestApi} == true"))
                    .process(exchange -> {
                        // Get REST API config
                        Map<String, Object> restApiConfig = exchange.getProperty("restApiConfig", Map.class);
                        
                        // Body: use custom JSON body or transformed data
                        String bodyType = restApiConfig != null ? (String) restApiConfig.getOrDefault("bodyType", "transformed") : "transformed";
                        String customBodyStr = restApiConfig != null ? (String) restApiConfig.get("customBody") : null;
                        if ("custom".equals(bodyType) && customBodyStr != null && !customBodyStr.isEmpty()) {
                            try {
                                ObjectMapper mapper = new ObjectMapper();
                                Object bodyObj = mapper.readValue(customBodyStr, Object.class);
                                exchange.getIn().setBody(bodyObj);
                                log.info("Using custom JSON body for REST API target");
                            } catch (Exception e) {
                                log.warn("Failed to parse custom body as JSON, using as string: {}", e.getMessage());
                                exchange.getIn().setBody(customBodyStr);
                            }
                        } else {
                            // Check if a specific transformation node is selected
                            Object transformedData = null;
                            if (restApiConfig != null) {
                                String selectedTransformationNodeId = (String) restApiConfig.get("selectedTransformationNodeId");
                                if (selectedTransformationNodeId != null && !selectedTransformationNodeId.isEmpty()) {
                                    transformedData = exchange.getProperty("transformationResult_" + selectedTransformationNodeId);
                                    if (transformedData != null) {
                                        log.info("Using mapped data from transformation node: {}", selectedTransformationNodeId);
                                    } else {
                                        log.warn("Selected transformation node {} not found, falling back to default transformed data", selectedTransformationNodeId);
                                    }
                                }
                            }
                            if (transformedData == null) {
                                transformedData = exchange.getProperty("transformedData");
                                if (transformedData == null) {
                                    transformedData = exchange.getIn().getBody();
                                }
                            }
                            exchange.getIn().setBody(transformedData);
                        }
                        
                        if (restApiConfig != null) {
                            String url = (String) restApiConfig.get("url");
                            String method = (String) restApiConfig.getOrDefault("method", "PUT");
                            Map<String, String> headers = (Map<String, String>) restApiConfig.get("headers");
                            
                            if (url != null && !url.isEmpty()) {
                                // Append query params to URL
                                List<?> queryParams = (List<?>) restApiConfig.get("queryParams");
                                if (queryParams != null && !queryParams.isEmpty()) {
                                    StringBuilder sb = new StringBuilder(url);
                                    boolean first = true;
                                    for (Object p : queryParams) {
                                        if (p instanceof Map) {
                                            @SuppressWarnings("unchecked")
                                            Map<String, String> param = (Map<String, String>) p;
                                            String k = param.get("key");
                                            String v = param.get("value");
                                            if (k != null && !k.isEmpty()) {
                                                sb.append(first ? '?' : '&');
                                                first = false;
                                                sb.append(URLEncoder.encode(k, StandardCharsets.UTF_8))
                                                  .append('=')
                                                  .append(URLEncoder.encode(v != null ? v : "", StandardCharsets.UTF_8));
                                            }
                                        }
                                    }
                                    url = sb.toString();
                                }
                                
                                exchange.getIn().setHeader(Exchange.HTTP_METHOD, method);
                                if (headers != null) {
                                    for (Map.Entry<String, String> header : headers.entrySet()) {
                                        exchange.getIn().setHeader(header.getKey(), header.getValue());
                                    }
                                } else {
                                    exchange.getIn().setHeader("Content-Type", "application/json");
                                }
                                exchange.getIn().setHeader("CamelHttpUri", url);
                                
                                String selectedNodeId = (String) restApiConfig.get("selectedTransformationNodeId");
                                log.info("Sending to REST API: {} {} with {} headers{}", 
                                    method, url, headers != null ? headers.size() : 0,
                                    selectedNodeId != null ? " (using transformation node: " + selectedNodeId + ")" : "");
                            }
                        }
                    })
                    .marshal().json(JsonLibrary.Jackson)
                    .toD("${header.CamelHttpUri}")
                    .log("REST API response received: ${body}")
                    .process(exchange -> {
                        // Store REST API response
                        Object restApiResponse = exchange.getIn().getBody();
                        exchange.setProperty("restApiResponse", restApiResponse);
                        log.info("REST API call completed successfully");
                    })
                .end()
            // Step 5: Send to REST API if configured (duplicate section - removing)
            .process(exchange -> {
                WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
                if (request != null && request.getRestApiConfig() != null) {
                    // Store REST API config in exchange property for later use
                    exchange.setProperty("restApiConfig", request.getRestApiConfig());
                    exchange.setProperty("shouldSendToRestApi", true);
                } else {
                    exchange.setProperty("shouldSendToRestApi", false);
                }
            })
            .choice()
                .when(simple("${exchangeProperty.shouldSendToRestApi} == true"))
                    .process(exchange -> {
                        Map<String, Object> restApiConfig = exchange.getProperty("restApiConfig", Map.class);
                        String bodyType = restApiConfig != null ? (String) restApiConfig.getOrDefault("bodyType", "transformed") : "transformed";
                        String customBodyStr = restApiConfig != null ? (String) restApiConfig.get("customBody") : null;
                        if ("custom".equals(bodyType) && customBodyStr != null && !customBodyStr.isEmpty()) {
                            try {
                                ObjectMapper mapper = new ObjectMapper();
                                Object bodyObj = mapper.readValue(customBodyStr, Object.class);
                                exchange.getIn().setBody(bodyObj);
                                log.info("Using custom JSON body for REST API target");
                            } catch (Exception e) {
                                log.warn("Failed to parse custom body as JSON, using as string: {}", e.getMessage());
                                exchange.getIn().setBody(customBodyStr);
                            }
                        } else {
                            Object transformedData = null;
                            if (restApiConfig != null) {
                                String selectedTransformationNodeId = (String) restApiConfig.get("selectedTransformationNodeId");
                                if (selectedTransformationNodeId != null && !selectedTransformationNodeId.isEmpty()) {
                                    transformedData = exchange.getProperty("transformationResult_" + selectedTransformationNodeId);
                                    if (transformedData != null) {
                                        log.info("Using mapped data from transformation node: {}", selectedTransformationNodeId);
                                    } else {
                                        log.warn("Selected transformation node {} not found, falling back to default transformed data", selectedTransformationNodeId);
                                    }
                                }
                            }
                            if (transformedData == null) {
                                transformedData = exchange.getProperty("transformedData");
                                if (transformedData == null) {
                                    transformedData = exchange.getIn().getBody();
                                }
                            }
                            exchange.getIn().setBody(transformedData);
                        }
                        if (restApiConfig != null) {
                            String url = (String) restApiConfig.get("url");
                            String method = (String) restApiConfig.getOrDefault("method", "PUT");
                            Map<String, String> headers = (Map<String, String>) restApiConfig.get("headers");
                            if (url != null && !url.isEmpty()) {
                                List<?> queryParams = (List<?>) restApiConfig.get("queryParams");
                                if (queryParams != null && !queryParams.isEmpty()) {
                                    StringBuilder sb = new StringBuilder(url);
                                    boolean first = true;
                                    for (Object p : queryParams) {
                                        if (p instanceof Map) {
                                            @SuppressWarnings("unchecked")
                                            Map<String, String> param = (Map<String, String>) p;
                                            String k = param.get("key");
                                            String v = param.get("value");
                                            if (k != null && !k.isEmpty()) {
                                                sb.append(first ? '?' : '&');
                                                first = false;
                                                sb.append(URLEncoder.encode(k, StandardCharsets.UTF_8))
                                                  .append('=')
                                                  .append(URLEncoder.encode(v != null ? v : "", StandardCharsets.UTF_8));
                                            }
                                        }
                                    }
                                    url = sb.toString();
                                }
                                exchange.getIn().setHeader(Exchange.HTTP_METHOD, method);
                                if (headers != null) {
                                    for (Map.Entry<String, String> header : headers.entrySet()) {
                                        exchange.getIn().setHeader(header.getKey(), header.getValue());
                                    }
                                } else {
                                    exchange.getIn().setHeader("Content-Type", "application/json");
                                }
                                exchange.getIn().setHeader("CamelHttpUri", url);
                                String selectedNodeId = (String) restApiConfig.get("selectedTransformationNodeId");
                                log.info("Sending to REST API: {} {} with {} headers{}",
                                    method, url, headers != null ? headers.size() : 0,
                                    selectedNodeId != null ? " (using transformation node: " + selectedNodeId + ")" : "");
                            }
                        }
                    })
                    .marshal().json(JsonLibrary.Jackson)
                    .toD("${header.CamelHttpUri}")
                    .log("REST API response received: ${body}")
                    .process(exchange -> {
                        Object restApiResponse = exchange.getIn().getBody();
                        exchange.setProperty("restApiResponse", restApiResponse);
                        log.info("REST API call completed successfully");
                    })
                .end()
            .process(exchange -> {
                // Build response
                WorkflowExecutionResponse response = new WorkflowExecutionResponse();
                response.setStatus("completed");
                response.setMessage("Workflow executed successfully");
                
                // Get output format to determine how to store the response
                String outputFormat = exchange.getProperty("outputFormat", String.class);
                
                // Convert body to Map to avoid serialization issues with InputStreamCache
                Object body = exchange.getIn().getBody();
                log.debug("Response body type: {}, class: {}, outputFormat: {}", 
                    body != null ? body.getClass().getName() : "null",
                    body != null ? body.getClass() : "null",
                    outputFormat);
                
                if (body instanceof Map) {
                    // Body is already a Map (from combined CSV/XML output or transformed data)
                    // Also store the transformed data separately for CSV regeneration
                    Map<String, Object> responseData = new HashMap<>((Map<String, Object>) body);
                    Object transformedDataObj = exchange.getProperty("transformedData");
                    if (transformedDataObj != null) {
                        responseData.put("data", transformedDataObj);
                    }
                    response.setData(responseData);
                    log.debug("Using body as Map directly");
                } else if (body instanceof String) {
                    String bodyStr = (String) body;
                    log.debug("Body is String, length: {}, first 100 chars: {}", 
                        bodyStr.length(), 
                        bodyStr.length() > 100 ? bodyStr.substring(0, 100) : bodyStr);
                    
                    // Check if it looks like JSON
                    String trimmed = bodyStr.trim();
                    if ((trimmed.startsWith("{") && trimmed.endsWith("}")) || 
                        (trimmed.startsWith("[") && trimmed.endsWith("]"))) {
                        // Try to parse as JSON
                        try {
                            ObjectMapper mapper = new ObjectMapper();
                            Object parsed = mapper.readValue(bodyStr, Object.class);
                            response.setData(parsed);
                            log.debug("Successfully parsed String body as JSON");
                        } catch (Exception e) {
                            log.warn("Failed to parse String body as JSON: {}. Using as plain string.", e.getMessage());
                            // If it's not JSON, wrap it in a map with format-specific key
                            Map<String, Object> dataMap = new HashMap<>();
                            if ("idocs".equals(outputFormat)) {
                                dataMap.put("idocs", bodyStr);
                            } else if ("xml".equals(outputFormat)) {
                                dataMap.put("xml", bodyStr);
                            } else if ("csv".equals(outputFormat)) {
                                dataMap.put("csv", bodyStr);
                            } else if ("json".equals(outputFormat)) {
                                dataMap.put("json", bodyStr);
                            } else {
                                dataMap.put("output", bodyStr);
                            }
                            // Also include transformed data if available
                            Object transformedDataObj = exchange.getProperty("transformedData");
                            if (transformedDataObj != null) {
                                dataMap.put("data", transformedDataObj);
                            }
                            response.setData(dataMap);
                        }
                    } else {
                        // Not JSON (could be CSV, XML, IDocs, or plain text) - wrap it with format-specific key
                        Map<String, Object> dataMap = new HashMap<>();
                        if ("idocs".equals(outputFormat)) {
                            dataMap.put("idocs", bodyStr);
                        } else if ("xml".equals(outputFormat)) {
                            dataMap.put("xml", bodyStr);
                        } else if ("csv".equals(outputFormat)) {
                            dataMap.put("csv", bodyStr);
                        } else {
                            dataMap.put("output", bodyStr);
                        }
                        // Also include transformed data if available
                        Object transformedDataObj = exchange.getProperty("transformedData");
                        if (transformedDataObj != null) {
                            dataMap.put("data", transformedDataObj);
                        }
                        response.setData(dataMap);
                        log.debug("Body is not JSON format, wrapped with format key: {}, transformed data included: {}", outputFormat, transformedDataObj != null);
                    }
                } else if (body != null) {
                    // For InputStreamCache or other types, convert to string first
                    try {
                        String bodyStr = exchange.getIn().getBody(String.class);
                        if (bodyStr != null && !bodyStr.isEmpty()) {
                            String trimmed = bodyStr.trim();
                            log.debug("Converted body to String, length: {}, first 100 chars: {}", 
                                bodyStr.length(),
                                bodyStr.length() > 100 ? bodyStr.substring(0, 100) : bodyStr);
                            
                            // Check if it looks like JSON
                            if ((trimmed.startsWith("{") && trimmed.endsWith("}")) || 
                                (trimmed.startsWith("[") && trimmed.endsWith("]"))) {
                                ObjectMapper mapper = new ObjectMapper();
                                Object parsed = mapper.readValue(bodyStr, Object.class);
                                response.setData(parsed);
                                log.debug("Successfully parsed converted body as JSON");
                            } else {
                                // Not JSON - wrap it with format-specific key
                                Map<String, Object> dataMap = new HashMap<>();
                                if ("idocs".equals(outputFormat)) {
                                    dataMap.put("idocs", bodyStr);
                                } else if ("xml".equals(outputFormat)) {
                                    dataMap.put("xml", bodyStr);
                                } else if ("csv".equals(outputFormat)) {
                                    dataMap.put("csv", bodyStr);
                                } else {
                                    dataMap.put("output", bodyStr);
                                }
                                // Also include transformed data if available
                                Object transformedDataObj = exchange.getProperty("transformedData");
                                if (transformedDataObj != null) {
                                    dataMap.put("data", transformedDataObj);
                                }
                                response.setData(dataMap);
                                log.debug("Converted body is not JSON, wrapped with format key: {}, transformed data included: {}", outputFormat, transformedDataObj != null);
                            }
                        } else {
                            response.setData(null);
                            log.debug("Body is null or empty");
                        }
                    } catch (Exception e) {
                        log.error("Failed to convert response body to String/Map: {}. Body type: {}", 
                            e.getMessage(), 
                            body.getClass().getName(), e);
                        // Fallback: create a simple map with error info
                        Map<String, Object> errorData = new HashMap<>();
                        errorData.put("error", "Failed to process response body");
                        errorData.put("bodyType", body.getClass().getName());
                        response.setData(errorData);
                    }
                } else {
                    response.setData(null);
                    log.debug("Body is null");
                }

                // Persist target (PUT/POST) response so backend can store createdId in stepOutputs
                Object restApiResp = exchange.getProperty("restApiResponse");
                if (restApiResp != null) {
                    if (response.getData() instanceof Map) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> data = new HashMap<>((Map<String, Object>) response.getData());
                        data.put("restApiResponse", restApiResp);
                        response.setData(data);
                    } else {
                        Map<String, Object> data = new HashMap<>();
                        data.put("restApiResponse", restApiResp);
                        if (response.getData() != null) {
                            data.put("output", response.getData());
                        }
                        response.setData(data);
                    }
                    log.debug("Added restApiResponse to response data for stepOutputs");
                }

                exchange.getIn().setBody(response);
                exchange.getIn().setHeader(Exchange.CONTENT_TYPE, "application/json");
            })
            .log("Workflow execution - response body before marshal: ${body}")
            .marshal().json()
            .convertBodyTo(String.class) // Convert to String to avoid stream consumption issues
            .log("Workflow execution - response body after marshal: ${body}")
            .setHeader(Exchange.CONTENT_TYPE, constant("application/json"))
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200))
            .log("Workflow execution completed");
    }

    /**
     * Helper method to get value by path from a map
     */
    @SuppressWarnings("unchecked")
    private static Object getValueByPathHelper(Map<String, Object> data, String path) {
        if (data == null || path == null || path.isEmpty()) {
            return null;
        }

        String[] parts = path.split("\\.");
        Object current = data;

        for (String part : parts) {
            if (current == null) {
                return null;
            }

            // Handle array notation like "items[0]" or "items[*]"
            if (part.contains("[")) {
                String[] arrayParts = part.split("\\[");
                String key = arrayParts[0];
                String indexStr = arrayParts[1].replace("]", "");

                if (current instanceof Map) {
                    current = ((Map<String, Object>) current).get(key);
                } else {
                    return null;
                }

                if (current instanceof List) {
                    if ("*".equals(indexStr)) {
                        return current;
                    } else {
                        try {
                            int index = Integer.parseInt(indexStr);
                            List<?> list = (List<?>) current;
                            if (index >= 0 && index < list.size()) {
                                current = list.get(index);
                            } else {
                                return null;
                            }
                        } catch (NumberFormatException e) {
                            return null;
                        }
                    }
                } else {
                    return null;
                }
            } else {
                if (current instanceof Map) {
                    current = ((Map<String, Object>) current).get(part);
                } else {
                    return null;
                }
            }
        }

        return current;
    }
}

