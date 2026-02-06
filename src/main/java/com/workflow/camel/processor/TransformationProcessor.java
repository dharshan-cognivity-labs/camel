package com.workflow.camel.processor;

import com.workflow.camel.model.WorkflowExecutionRequest;
import com.workflow.camel.service.CamelTransformationService;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.SimpleDateFormat;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Processor for applying field transformations using Apache Camel's built-in transformation capabilities.
 * This processor delegates to CamelTransformationService which uses Camel's Simple language, MVEL, and built-in processors.
 */
public class TransformationProcessor implements Processor {
    private static final Logger log = LoggerFactory.getLogger(TransformationProcessor.class);
    private final CamelTransformationService transformationService;

    public TransformationProcessor(CamelTransformationService transformationService) {
        this.transformationService = transformationService;
    }

    // Default constructor for backward compatibility
    public TransformationProcessor() {
        this.transformationService = null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void process(Exchange exchange) throws Exception {
        Map<String, Object> sourceData = exchange.getIn().getBody(Map.class);
        WorkflowExecutionRequest request = exchange.getProperty("request", WorkflowExecutionRequest.class);
        
        // Always start with empty result - we will only add target fields from mappings
        Map<String, Object> transformed = new HashMap<>();
        
        if (request == null || request.getTransformationRules() == null || request.getTransformationRules().isEmpty()) {
            log.warn("No transformation rules found. Output will be empty. Please configure field mappings in transformation node.");
            exchange.getIn().setBody(transformed);
            return;
        }

        log.info("Applying transformations to data. Source data has {} fields", sourceData != null ? sourceData.size() : 0);
        
        // Process each transformation rule and store results per node ID
        Map<String, Map<String, Object>> transformationResultsByNode = new HashMap<>();
        
        for (Map.Entry<String, Object> ruleEntry : request.getTransformationRules().entrySet()) {
            String nodeId = ruleEntry.getKey();
            Object ruleObj = ruleEntry.getValue();
            
            if (!(ruleObj instanceof Map)) {
                log.warn("Transformation rule for node {} is not a Map, skipping", nodeId);
                continue;
            }

            @SuppressWarnings("unchecked")
            Map<String, Object> rule = (Map<String, Object>) ruleObj;
            String ruleType = (String) rule.get("type");

            // Process each transformation node separately
            Map<String, Object> nodeTransformed = new HashMap<>();

            if ("mapping".equals(ruleType)) {
                // New mapping-based transformation using Apache Camel
                @SuppressWarnings("unchecked")
                Map<String, Object> mapping = (Map<String, Object>) rule.get("mapping");
                if (mapping != null) {
                    if (transformationService != null) {
                        // Use Camel transformation service
                        @SuppressWarnings("unchecked")
                        List<Map<String, Object>> fieldMappings = (List<Map<String, Object>>) mapping.get("fieldMappings");
                        if (fieldMappings != null && !fieldMappings.isEmpty()) {
                            log.info("Applying {} field mappings for node {} to transform source data to target schema", fieldMappings.size(), nodeId);
                            nodeTransformed = transformationService.applyFieldMappings(sourceData, fieldMappings);
                            log.info("Transformation for node {} completed. Output contains {} target fields: {}", 
                                nodeId, nodeTransformed.size(), nodeTransformed.keySet());
                        } else {
                            log.warn("Transformation mapping for node {} has no fieldMappings. Output will be empty.", nodeId);
                        }
                    } else {
                        // Fallback to legacy implementation
                        log.warn("Transformation service not available, using fallback implementation for node {}", nodeId);
                        nodeTransformed = applyFieldMappings(sourceData, mapping);
                    }
                } else {
                    log.warn("Transformation rule for node {} has no mapping object", nodeId);
                }
            } else {
                // Legacy expression-based transformation
                log.debug("Applying legacy transformation rule for node {}", nodeId);
                // Legacy transformations are handled separately if needed
            }
            
            // Store result for this specific transformation node
            transformationResultsByNode.put(nodeId, nodeTransformed);
            
            // For backward compatibility, also update the combined transformed result
            // (use the last transformation node's result as the default)
            transformed = nodeTransformed;
        }
        
        // Store transformation results per node ID in exchange properties
        for (Map.Entry<String, Map<String, Object>> entry : transformationResultsByNode.entrySet()) {
            String nodeId = entry.getKey();
            Map<String, Object> nodeResult = entry.getValue();
            exchange.setProperty("transformationResult_" + nodeId, nodeResult);
            log.debug("Stored transformation result for node {} with {} fields", nodeId, nodeResult.size());
        }

        // Always use transformed data (which contains only mapped target fields)
        // Never pass through source data - only target fields from mappings
        // Default to the last transformation node's result, or empty map if no transformations
        exchange.getIn().setBody(transformed);
        
        if (transformed.isEmpty()) {
            log.warn("Transformation result is empty. No target fields were mapped. Please configure field mappings in the transformation node.");
        } else {
            log.info("Transformation successful. Output contains {} target fields only: {}", 
                transformed.size(), transformed.keySet());
        }
    }

    private Map<String, Object> applyFieldMappings(Map<String, Object> sourceData, Map<String, Object> mapping) {
        Map<String, Object> result = new HashMap<>();
        
        List<Map<String, Object>> fieldMappings = (List<Map<String, Object>>) mapping.get("fieldMappings");
        if (fieldMappings == null || fieldMappings.isEmpty()) {
            log.warn("No field mappings found in transformation mapping");
            return result;
        }

        // Group mappings by target field to handle multiple sources -> one target
        Map<String, List<Map<String, Object>>> mappingsByTarget = new HashMap<>();
        
        for (Map<String, Object> fieldMapping : fieldMappings) {
            String targetField = (String) fieldMapping.get("targetField");
            if (targetField == null || targetField.isEmpty()) {
                log.warn("Skipping mapping with empty target field");
                continue;
            }
            mappingsByTarget.computeIfAbsent(targetField, k -> new ArrayList<>()).add(fieldMapping);
        }

        // Process each target field
        for (Map.Entry<String, List<Map<String, Object>>> entry : mappingsByTarget.entrySet()) {
            String targetField = entry.getKey();
            List<Map<String, Object>> targetMappings = entry.getValue();

            if (targetMappings.size() == 1) {
                // Single mapping - process normally
                Map<String, Object> fieldMapping = targetMappings.get(0);
                String sourceField = (String) fieldMapping.get("sourceField");
                String transformationType = (String) fieldMapping.get("transformationType");
                Map<String, Object> transformationConfig = (Map<String, Object>) fieldMapping.get("transformationConfig");
                Object defaultValue = fieldMapping.get("defaultValue");

                // Get source value
                Object sourceValue = null;
                if (sourceField != null && !sourceField.isEmpty()) {
                    sourceValue = getValueByPath(sourceData, sourceField);
                }

                // Check for transformation chain (array of transformations)
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> transformationChain = (List<Map<String, Object>>) fieldMapping.get("transformationChain");
                
                Object transformedValue;
                if (transformationChain != null && !transformationChain.isEmpty()) {
                    // Apply transformations in sequence
                    transformedValue = sourceValue;
                    for (Map<String, Object> chainConfig : transformationChain) {
                        String chainType = (String) chainConfig.get("type");
                        transformedValue = applyTransformation(
                                transformedValue,
                                chainType,
                                chainConfig,
                                sourceData
                        );
                    }
                } else {
                    // Apply single transformation
                    transformedValue = applyTransformation(
                        sourceValue,
                        transformationType,
                        transformationConfig,
                        sourceData
                    );
                }

                // Use default if value is null/undefined
                if (transformedValue == null && defaultValue != null) {
                    transformedValue = defaultValue;
                }

                result.put(targetField, transformedValue);
            } else {
                // Multiple mappings to same target - combine them
                // Check if any mapping uses concatenate transformation
                Map<String, Object> concatenateMapping = targetMappings.stream()
                        .filter(m -> "concatenate".equals(m.get("transformationType")))
                        .findFirst()
                        .orElse(null);

                if (concatenateMapping != null) {
                    // Use the concatenate transformation
                    Map<String, Object> transformationConfig = (Map<String, Object>) concatenateMapping.get("transformationConfig");
                    Object concatenatedValue = applyTransformation(null, "concatenate", transformationConfig, sourceData);
                    result.put(targetField, concatenatedValue);
                } else {
                    // No concatenate - automatically combine all source values
                    List<String> values = new ArrayList<>();

                    for (Map<String, Object> fieldMapping : targetMappings) {
                        String sourceField = (String) fieldMapping.get("sourceField");
                        String transformationType = (String) fieldMapping.get("transformationType");
                        Map<String, Object> transformationConfig = (Map<String, Object>) fieldMapping.get("transformationConfig");
                        Object defaultValue = fieldMapping.get("defaultValue");

                        // Get source value
                        Object sourceValue = null;
                        if (sourceField != null && !sourceField.isEmpty()) {
                            sourceValue = getValueByPath(sourceData, sourceField);
                        }

                        // Apply transformation
                        Object transformedValue = applyTransformation(
                            sourceValue,
                            transformationType,
                            transformationConfig,
                            sourceData
                        );

                        // Use default if value is null/undefined
                        if (transformedValue == null && defaultValue != null) {
                            transformedValue = defaultValue;
                        }

                        if (transformedValue != null) {
                            values.add(String.valueOf(transformedValue));
                        }
                    }

                    // Combine values with default separator (space)
                    String combinedValue = String.join(" ", values);
                    result.put(targetField, combinedValue);
                }
            }
        }

        return result;
    }

    @SuppressWarnings("unchecked")
    private Object getValueByPath(Map<String, Object> data, String path) {
        if (data == null || path == null || path.isEmpty()) {
            return null;
        }

        String[] parts = path.split("\\.");
        Object current = data;

        for (String part : parts) {
            if (current == null) {
                return null;
            }

            // Check if part contains array index notation like "items[0]" or "items[*]"
            Pattern arrayPattern = Pattern.compile("^(.+)\\[(\\d+|\\*)\\]$");
            Matcher matcher = arrayPattern.matcher(part);
            
            if (matcher.matches()) {
                String arrayKey = matcher.group(1);
                String indexStr = matcher.group(2);
                
                // Get the array/list
                if (current instanceof Map) {
                    current = ((Map<String, Object>) current).get(arrayKey);
                } else {
                    return null;
                }
                
                if (!(current instanceof java.util.List)) {
                    return null;
                }
                
                java.util.List<?> list = (java.util.List<?>) current;
                
                // If index is *, return the whole list (for expressions)
                // If index is a number, return that element
                if ("*".equals(indexStr)) {
                    // For expressions, return the list as-is
                    // The expression evaluator can handle it
                    current = list;
                } else {
                    try {
                        int arrayIndex = Integer.parseInt(indexStr);
                        if (arrayIndex >= 0 && arrayIndex < list.size()) {
                            current = list.get(arrayIndex);
                        } else {
                            return null;
                        }
                    } catch (NumberFormatException e) {
                        return null;
                    }
                }
            } else {
                // Regular property access
                if (current instanceof Map) {
                    current = ((Map<String, Object>) current).get(part);
                } else {
                    return null;
                }
            }
        }

        return current;
    }

    @SuppressWarnings("unchecked")
    private Object applyTransformation(
        Object value,
        String transformationType,
        Map<String, Object> config,
        Map<String, Object> sourceData
    ) {
        if (transformationType == null || "direct".equals(transformationType)) {
            return value;
        }

        try {
            switch (transformationType) {
                case "default":
                    return value != null ? value : config.get("defaultValue");

                case "data-cleansing":
                    return applyDataCleansing(value, config);

                case "type-cast":
                    return applyTypeCast(value, config);

                case "expression":
                    return applyExpression(value, config, sourceData);

                case "concatenate":
                    return applyConcatenate(config, sourceData);

                case "value-mapping":
                    return applyValueMapping(value, config);

                case "date-format":
                    return applyDateFormat(value, config);

                case "conditional":
                    return applyConditional(value, config, sourceData);

                default:
                    log.warn("Unknown transformation type: {}", transformationType);
                    return value;
            }
        } catch (Exception e) {
            log.error("Error applying transformation {}: {}", transformationType, e.getMessage(), e);
            return value;
        }
    }

    private Object applyDataCleansing(Object value, Map<String, Object> config) {
        if (value == null) {
            return null;
        }

        String str = String.valueOf(value);

        // Trim whitespace - handle both boolean and string "true" values
        Object trimConfig = config.get("trim");
        if (trimConfig != null) {
            boolean shouldTrim = false;
            if (trimConfig instanceof Boolean) {
                shouldTrim = (Boolean) trimConfig;
            } else if (trimConfig instanceof String) {
                shouldTrim = "true".equalsIgnoreCase((String) trimConfig);
            } else if (trimConfig instanceof Number) {
                shouldTrim = ((Number) trimConfig).intValue() != 0;
            }
            
            if (shouldTrim) {
                str = str.trim();
            }
        }

        // Case conversion
        String caseConversion = (String) config.get("caseConversion");
        if (caseConversion != null) {
            switch (caseConversion) {
                case "upper":
                    str = str.toUpperCase();
                    break;
                case "lower":
                    str = str.toLowerCase();
                    break;
                case "title":
                    str = toTitleCase(str);
                    break;
            }
        }

        // Remove special characters
        if (Boolean.TRUE.equals(config.get("removeSpecialChars"))) {
            str = str.replaceAll("[^a-zA-Z0-9\\s]", "");
        }

        return str;
    }

    private String toTitleCase(String str) {
        if (str == null || str.isEmpty()) {
            return str;
        }
        String[] words = str.split("\\s+");
        StringBuilder result = new StringBuilder();
        for (String word : words) {
            if (word.length() > 0) {
                result.append(Character.toUpperCase(word.charAt(0)))
                       .append(word.substring(1).toLowerCase())
                       .append(" ");
            }
        }
        return result.toString().trim();
    }

    private Object applyTypeCast(Object value, Map<String, Object> config) {
        if (value == null) {
            return null;
        }

        String targetType = (String) config.get("targetType");
        if (targetType == null) {
            return value;
        }

        try {
            switch (targetType) {
                case "string":
                    return String.valueOf(value);
                case "number":
                    if (value instanceof Number) {
                        return value;
                    }
                    return Double.parseDouble(String.valueOf(value));
                case "boolean":
                    if (value instanceof Boolean) {
                        return value;
                    }
                    String str = String.valueOf(value).toLowerCase();
                    return "true".equals(str) || "1".equals(str) || "yes".equals(str) || "y".equals(str);
                case "date":
                    // Try to parse as date
                    try {
                        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
                        return sdf.parse(String.valueOf(value));
                    } catch (Exception e) {
                        log.warn("Error parsing date: {}", e.getMessage());
                        return value;
                    }
                default:
                    return value;
            }
        } catch (Exception e) {
            log.warn("Error casting {} to {}: {}", value, targetType, e.getMessage());
            return value;
        }
    }

    @SuppressWarnings("unchecked")
    private Object applyExpression(Object value, Map<String, Object> config, Map<String, Object> sourceData) {
        String expression = (String) config.get("expression");
        if (expression == null || expression.isEmpty()) {
            return value;
        }

        // Simple expression evaluation
        // In production, use a proper expression evaluator like MVEL or SpEL
        try {
            // This is a simplified evaluator - in production, use a proper expression engine
            // For now, just return the value if expression contains $input.fieldName
            if (expression.contains("$input.")) {
                // Extract field path
                String fieldPath = expression.substring(expression.indexOf("$input.") + 7);
                if (fieldPath.contains(" ")) {
                    fieldPath = fieldPath.substring(0, fieldPath.indexOf(" "));
                }
                Object fieldValue = getValueByPath(sourceData, fieldPath);
                
                // Simple string concatenation
                if (expression.contains("+")) {
                    String[] parts = expression.split("\\+");
                    StringBuilder result = new StringBuilder();
                    for (String part : parts) {
                        part = part.trim().replace("\"", "").replace("'", "");
                        if (part.startsWith("$input.")) {
                            String path = part.substring(7);
                            Object val = getValueByPath(sourceData, path);
                            result.append(val != null ? val : "");
                        } else {
                            result.append(part);
                        }
                    }
                    return result.toString();
                }
                
                return fieldValue;
            }
            
            return value;
        } catch (Exception e) {
            log.error("Error evaluating expression {}: {}", expression, e.getMessage());
            return value;
        }
    }

    private Object applyConcatenate(Map<String, Object> config, Map<String, Object> sourceData) {
        List<String> fields = (List<String>) config.get("concatenateFields");
        String separator = (String) config.get("separator");
        String prefix = (String) config.get("prefix");
        String suffix = (String) config.get("suffix");

        if (fields == null || fields.isEmpty()) {
            return "";
        }

        StringBuilder result = new StringBuilder();
        if (prefix != null) {
            result.append(prefix);
        }

        for (int i = 0; i < fields.size(); i++) {
            if (i > 0 && separator != null) {
                result.append(separator);
            }
            Object fieldValue = getValueByPath(sourceData, fields.get(i));
            result.append(fieldValue != null ? fieldValue : "");
        }

        if (suffix != null) {
            result.append(suffix);
        }

        return result.toString();
    }

    @SuppressWarnings("unchecked")
    private Object applyValueMapping(Object value, Map<String, Object> config) {
        Map<String, Object> lookupTable = (Map<String, Object>) config.get("lookupTable");
        if (lookupTable == null) {
            return value;
        }

        List<Map<String, Object>> mappings = (List<Map<String, Object>>) lookupTable.get("mappings");
        if (mappings == null) {
            return value;
        }

        String valueStr = String.valueOf(value);
        for (Map<String, Object> mapping : mappings) {
            if (valueStr.equals(String.valueOf(mapping.get("source")))) {
                return mapping.get("target");
            }
        }

        return value;
    }

    private Object applyDateFormat(Object value, Map<String, Object> config) {
        if (value == null) {
            return null;
        }

        String dateFormat = (String) config.get("dateFormat");
        if (dateFormat == null || dateFormat.isEmpty()) {
            return value;
        }

        try {
            // Try to parse and format the date
            SimpleDateFormat sdf = new SimpleDateFormat(dateFormat);
            if (value instanceof Date) {
                return sdf.format((Date) value);
            } else {
                // Try to parse as string first
                Date date = new SimpleDateFormat("yyyy-MM-dd").parse(String.valueOf(value));
                return sdf.format(date);
            }
        } catch (Exception e) {
            log.warn("Error formatting date {} with format {}: {}", value, dateFormat, e.getMessage());
            return value;
        }
    }

    private Object applyConditional(Object value, Map<String, Object> config, Map<String, Object> sourceData) {
        List<Map<String, Object>> conditions = (List<Map<String, Object>>) config.get("conditions");
        Object thenValue = config.get("thenValue");
        Object elseValue = config.get("elseValue");

        if (conditions == null || conditions.isEmpty()) {
            return value;
        }

        // Evaluate conditions
        boolean conditionMet = evaluateConditions(conditions, sourceData);

        return conditionMet ? thenValue : elseValue;
    }

    @SuppressWarnings("unchecked")
    private boolean evaluateConditions(List<Map<String, Object>> conditions, Map<String, Object> sourceData) {
        boolean result = true;
        String logicalOperator = "AND";

        for (Map<String, Object> condition : conditions) {
            String field = (String) condition.get("field");
            String operator = (String) condition.get("operator");
            Object expectedValue = condition.get("value");
            String op = (String) condition.get("logicalOperator");
            if (op != null) {
                logicalOperator = op;
            }

            Object fieldValue = getValueByPath(sourceData, field);
            boolean conditionResult = evaluateCondition(fieldValue, operator, expectedValue);

            if ("AND".equals(logicalOperator)) {
                result = result && conditionResult;
            } else {
                result = result || conditionResult;
            }
        }

        return result;
    }

    private boolean evaluateCondition(Object fieldValue, String operator, Object expectedValue) {
        if (fieldValue == null) {
            return false;
        }

        switch (operator) {
            case "equals":
                return String.valueOf(fieldValue).equals(String.valueOf(expectedValue));
            case "not-equals":
                return !String.valueOf(fieldValue).equals(String.valueOf(expectedValue));
            case "greater-than":
                try {
                    double fv = Double.parseDouble(String.valueOf(fieldValue));
                    double ev = Double.parseDouble(String.valueOf(expectedValue));
                    return fv > ev;
                } catch (NumberFormatException e) {
                    return false;
                }
            case "less-than":
                try {
                    double fv = Double.parseDouble(String.valueOf(fieldValue));
                    double ev = Double.parseDouble(String.valueOf(expectedValue));
                    return fv < ev;
                } catch (NumberFormatException e) {
                    return false;
                }
            case "contains":
                return String.valueOf(fieldValue).contains(String.valueOf(expectedValue));
            case "starts-with":
                return String.valueOf(fieldValue).startsWith(String.valueOf(expectedValue));
            case "ends-with":
                return String.valueOf(fieldValue).endsWith(String.valueOf(expectedValue));
            default:
                return false;
        }
    }
}

