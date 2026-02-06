package com.workflow.camel.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public class WorkflowExecutionRequest {
    private String workflowId;
    private String supplierId;
    private OAuthConfig oauthConfig;
    private String outputFormat; // "csv", "xml", or "both"
    private Map<String, Object> transformationRules;
    private Map<String, Object> restApiConfig; // REST API configuration for target node (optional)
    private Map<String, Object> restApiSourceConfig; // REST API configuration for source node (optional)
    private Map<String, Object> mockApiSourceConfig; // Mock API configuration for source node (optional)

    // Getters and Setters
    public String getWorkflowId() {
        return workflowId;
    }

    public void setWorkflowId(String workflowId) {
        this.workflowId = workflowId;
    }

    public String getSupplierId() {
        return supplierId;
    }

    public void setSupplierId(String supplierId) {
        this.supplierId = supplierId;
    }

    public OAuthConfig getOauthConfig() {
        return oauthConfig;
    }

    public void setOauthConfig(OAuthConfig oauthConfig) {
        this.oauthConfig = oauthConfig;
    }

    public String getOutputFormat() {
        return outputFormat;
    }

    public void setOutputFormat(String outputFormat) {
        this.outputFormat = outputFormat;
    }

    public Map<String, Object> getTransformationRules() {
        return transformationRules;
    }

    public void setTransformationRules(Map<String, Object> transformationRules) {
        this.transformationRules = transformationRules;
    }

    public Map<String, Object> getRestApiConfig() {
        return restApiConfig;
    }

    public void setRestApiConfig(Map<String, Object> restApiConfig) {
        this.restApiConfig = restApiConfig;
    }

    public Map<String, Object> getRestApiSourceConfig() {
        return restApiSourceConfig;
    }

    public void setRestApiSourceConfig(Map<String, Object> restApiSourceConfig) {
        this.restApiSourceConfig = restApiSourceConfig;
    }

    public Map<String, Object> getMockApiSourceConfig() {
        return mockApiSourceConfig;
    }

    public void setMockApiSourceConfig(Map<String, Object> mockApiSourceConfig) {
        this.mockApiSourceConfig = mockApiSourceConfig;
    }
}

