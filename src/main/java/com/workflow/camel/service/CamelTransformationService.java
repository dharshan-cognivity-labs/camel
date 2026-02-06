package com.workflow.camel.service;

import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.support.DefaultExchange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Service for applying transformations using Apache Camel's built-in transformation capabilities.
 * This service uses Camel's Simple language, MVEL, and built-in processors for all transformations.
 */
@Service
public class CamelTransformationService {
    private static final Logger log = LoggerFactory.getLogger(CamelTransformationService.class);
    private final CamelContext camelContext;
    private ProducerTemplate producerTemplate;

    @Autowired
    public CamelTransformationService(CamelContext camelContext) {
        this.camelContext = camelContext;
    }

    private ProducerTemplate getProducerTemplate() {
        if (producerTemplate == null) {
            producerTemplate = camelContext.createProducerTemplate();
        }
        return producerTemplate;
    }

    /**
     * Apply a single transformation to a value using Apache Camel
     */
    @SuppressWarnings("unchecked")
    public Object applyTransformation(
            Object value,
            String transformationType,
            Map<String, Object> config,
            Map<String, Object> sourceData
    ) {
        if (transformationType == null || "direct".equals(transformationType)) {
            return value;
        }

        try {
            // Create a temporary route for this transformation
            String routeId = "transform-" + UUID.randomUUID().toString();
            Exchange exchange = new DefaultExchange(camelContext);
            exchange.getIn().setBody(value);
            exchange.setProperty("sourceData", sourceData);
            exchange.setProperty("config", config);

            // Build transformation route using Camel DSL
            RouteBuilder routeBuilder = buildTransformationRoute(routeId, transformationType, config);
            camelContext.addRoutes(routeBuilder);

            try {
                // Execute transformation
                Exchange resultExchange = getProducerTemplate().send("direct:" + routeId, exchange);
                return resultExchange.getIn().getBody();
            } finally {
                // Clean up temporary route
                try {
                    camelContext.getRouteController().stopRoute(routeId);
                    camelContext.removeRoute(routeId);
                } catch (Exception e) {
                    log.warn("Error removing temporary route: {}", e.getMessage());
                }
            }
        } catch (Exception e) {
            log.error("Error applying Camel transformation {}: {}", transformationType, e.getMessage(), e);
            return value;
        }
    }

    /**
     * Apply field mappings using Apache Camel transformations
     * Handles multiple source fields mapping to a single target field by combining them
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> applyFieldMappings(
            Map<String, Object> sourceData,
            List<Map<String, Object>> fieldMappings
    ) {
        Map<String, Object> result = new HashMap<>();
        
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
                    // Apply single transformation using Camel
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

                setValueByPath(result, targetField, transformedValue);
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
                    setValueByPath(result, targetField, concatenatedValue);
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

                        // Apply transformation using Camel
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
                    setValueByPath(result, targetField, combinedValue);
                }
            }
        }

        return result;
    }

    /**
     * Build a Camel route for a specific transformation type
     */
    private RouteBuilder buildTransformationRoute(String routeId, String transformationType, Map<String, Object> config) {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("direct:" + routeId)
                    .process(exchange -> {
                        Object value = exchange.getIn().getBody();
                        Map<String, Object> sourceData = exchange.getProperty("sourceData", Map.class);
                        Map<String, Object> configMap = exchange.getProperty("config", Map.class);

                        Object result = applyCamelTransformation(value, transformationType, configMap, sourceData);
                        exchange.getIn().setBody(result);
                    });
            }
        };
    }

    /**
     * Apply transformation using Camel's built-in capabilities
     */
    @SuppressWarnings("unchecked")
    private Object applyCamelTransformation(
            Object value,
            String transformationType,
            Map<String, Object> config,
            Map<String, Object> sourceData
    ) {
        try {
            switch (transformationType) {
                case "default":
                    return value != null ? value : config.get("defaultValue");

                case "data-cleansing":
                    return applyDataCleansingCamel(value, config);

                case "type-cast":
                    return applyTypeCastCamel(value, config);

                case "expression":
                    return applyExpressionCamel(value, config, sourceData);

                case "concatenate":
                    return applyConcatenateCamel(config, sourceData);

                case "value-mapping":
                    return applyValueMappingCamel(value, config);

                case "date-format":
                    return applyDateFormatCamel(value, config);

                case "conditional":
                    return applyConditionalCamel(value, config, sourceData);

                case "substring":
                    return applySubstringCamel(value, config);

                case "boolean-convert":
                    return applyBooleanConvertCamel(value, config);

                case "aggregate":
                    return applyAggregateCamel(value, config, sourceData);

                case "flatten":
                    return applyFlattenCamel(value, config);

                case "nest":
                    return applyNestCamel(value, config);

                default:
                    log.warn("Unknown transformation type: {}", transformationType);
                    return value;
            }
        } catch (Exception e) {
            log.error("Error applying Camel transformation {}: {}", transformationType, e.getMessage(), e);
            return value;
        }
    }

    // Data Cleansing using Camel Simple
    private Object applyDataCleansingCamel(Object value, Map<String, Object> config) {
        if (value == null) return null;
        String str = String.valueOf(value);
        log.debug("Data cleansing input: '{}', config: {}", str, config);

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
                String beforeTrim = str;
                str = str.trim();
                log.debug("Data cleansing trim: '{}' -> '{}'", beforeTrim, str);
            }
        }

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

        if (Boolean.TRUE.equals(config.get("removeSpecialChars"))) {
            str = str.replaceAll("[^a-zA-Z0-9\\s]", "");
        }

        return str;
    }

    // Type Cast using Camel conversions
    private Object applyTypeCastCamel(Object value, Map<String, Object> config) {
        if (value == null) return null;

        String targetType = (String) config.get("targetType");
        if (targetType == null) return value;

        try {
            switch (targetType) {
                case "string":
                    return String.valueOf(value);
                case "number":
                case "decimal":
                    if (value instanceof Number) return value;
                    return Double.parseDouble(String.valueOf(value));
                case "integer":
                    if (value instanceof Number) return ((Number) value).intValue();
                    return Integer.parseInt(String.valueOf(value));
                case "boolean":
                    if (value instanceof Boolean) return value;
                    String str = String.valueOf(value).toLowerCase();
                    return "true".equals(str) || "1".equals(str) || "yes".equals(str) || "y".equals(str);
                case "date":
                    // Camel can handle date conversions
                    return new java.text.SimpleDateFormat("yyyy-MM-dd").parse(String.valueOf(value));
                default:
                    return value;
            }
        } catch (Exception e) {
            log.warn("Error casting {} to {}: {}", value, targetType, e.getMessage());
            return value;
        }
    }

    // Expression using Camel MVEL
    @SuppressWarnings("unchecked")
    private Object applyExpressionCamel(Object value, Map<String, Object> config, Map<String, Object> sourceData) {
        String expression = (String) config.get("expression");
        if (expression == null || expression.isEmpty()) {
            return value;
        }

        try {
            // Use Camel MVEL for expression evaluation
            Exchange exchange = new DefaultExchange(camelContext);
            exchange.getIn().setBody(value);
            exchange.setProperty("$input", sourceData);
            exchange.setProperty("$value", value);

            // Replace $input.fieldName with ${exchangeProperty.$input.fieldName} for Camel Simple
            String camelExpression = expression
                    .replace("$input.", "${exchangeProperty.$input.")
                    .replace("$value", "${body}");

            // For complex expressions, use MVEL
            if (expression.contains("$input.") || expression.contains("$value")) {
                // Use Camel's built-in expression evaluation
                org.apache.camel.Expression exp = camelContext.resolveLanguage("simple").createExpression(camelExpression);
                return exp.evaluate(exchange, Object.class);
            }

            return value;
        } catch (Exception e) {
            log.error("Error evaluating expression {}: {}", expression, e.getMessage());
            return value;
        }
    }

    // Concatenate
    @SuppressWarnings("unchecked")
    private Object applyConcatenateCamel(Map<String, Object> config, Map<String, Object> sourceData) {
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

    // Value Mapping
    @SuppressWarnings("unchecked")
    private Object applyValueMappingCamel(Object value, Map<String, Object> config) {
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

        Object defaultValue = config.get("lookupDefaultValue");
        return defaultValue != null ? defaultValue : value;
    }

    // Date Format
    private Object applyDateFormatCamel(Object value, Map<String, Object> config) {
        if (value == null) return null;

        String dateFormat = (String) config.get("dateFormat");
        if (dateFormat == null || dateFormat.isEmpty()) {
            return value;
        }

        try {
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat(dateFormat);
            if (value instanceof Date) {
                return sdf.format((Date) value);
            } else {
                Date date = new java.text.SimpleDateFormat("yyyy-MM-dd").parse(String.valueOf(value));
                return sdf.format(date);
            }
        } catch (Exception e) {
            log.warn("Error formatting date {} with format {}: {}", value, dateFormat, e.getMessage());
            return value;
        }
    }

    // Conditional
    @SuppressWarnings("unchecked")
    private Object applyConditionalCamel(Object value, Map<String, Object> config, Map<String, Object> sourceData) {
        List<Map<String, Object>> conditions = (List<Map<String, Object>>) config.get("conditions");
        Object thenValue = config.get("thenValue");
        Object elseValue = config.get("elseValue");

        if (conditions == null || conditions.isEmpty()) {
            return value;
        }

        boolean conditionMet = evaluateConditions(conditions, sourceData);
        return conditionMet ? thenValue : elseValue;
    }

    // Substring
    private Object applySubstringCamel(Object value, Map<String, Object> config) {
        if (value == null || !(value instanceof String)) {
            return value;
        }

        String str = (String) value;
        Integer start = (Integer) config.get("substringStart");
        Integer end = (Integer) config.get("substringEnd");
        Integer length = (Integer) config.get("substringLength");

        if (start != null && end != null) {
            return str.substring(start, end);
        } else if (start != null && length != null) {
            return str.substring(start, Math.min(start + length, str.length()));
        } else if (start != null) {
            return str.substring(start);
        }

        return str;
    }

    // Boolean Convert
    @SuppressWarnings("unchecked")
    private Object applyBooleanConvertCamel(Object value, Map<String, Object> config) {
        if (value instanceof Boolean) {
            return value;
        }

        String valueStr = String.valueOf(value);
        List<String> trueValues = (List<String>) config.get("booleanTrueValues");
        List<String> falseValues = (List<String>) config.get("booleanFalseValues");
        Boolean caseSensitive = (Boolean) config.getOrDefault("booleanCaseSensitive", false);

        if (trueValues != null) {
            for (String trueVal : trueValues) {
                if (caseSensitive ? valueStr.equals(trueVal) : valueStr.equalsIgnoreCase(trueVal)) {
                    return true;
                }
            }
        }

        if (falseValues != null) {
            for (String falseVal : falseValues) {
                if (caseSensitive ? valueStr.equals(falseVal) : valueStr.equalsIgnoreCase(falseVal)) {
                    return false;
                }
            }
        }

        return Boolean.valueOf(valueStr);
    }

    // Aggregate
    @SuppressWarnings("unchecked")
    private Object applyAggregateCamel(Object value, Map<String, Object> config, Map<String, Object> sourceData) {
        if (!(value instanceof List)) {
            return value;
        }

        List<?> list = (List<?>) value;
        String function = (String) config.get("aggregateFunction");
        String field = (String) config.get("aggregateField");

        if (function == null) return value;

        switch (function) {
            case "sum":
                return list.stream()
                        .mapToDouble(item -> {
                            Object val = field != null ? getValueByPath((Map<String, Object>) item, field) : item;
                            return val instanceof Number ? ((Number) val).doubleValue() : 0.0;
                        })
                        .sum();
            case "avg":
                return list.stream()
                        .mapToDouble(item -> {
                            Object val = field != null ? getValueByPath((Map<String, Object>) item, field) : item;
                            return val instanceof Number ? ((Number) val).doubleValue() : 0.0;
                        })
                        .average()
                        .orElse(0.0);
            case "min":
                return list.stream()
                        .mapToDouble(item -> {
                            Object val = field != null ? getValueByPath((Map<String, Object>) item, field) : item;
                            return val instanceof Number ? ((Number) val).doubleValue() : Double.MAX_VALUE;
                        })
                        .min()
                        .orElse(0.0);
            case "max":
                return list.stream()
                        .mapToDouble(item -> {
                            Object val = field != null ? getValueByPath((Map<String, Object>) item, field) : item;
                            return val instanceof Number ? ((Number) val).doubleValue() : Double.MIN_VALUE;
                        })
                        .max()
                        .orElse(0.0);
            case "count":
                return list.size();
            case "first":
                return list.isEmpty() ? null : list.get(0);
            case "last":
                return list.isEmpty() ? null : list.get(list.size() - 1);
            default:
                return value;
        }
    }

    // Flatten
    private Object applyFlattenCamel(Object value, Map<String, Object> config) {
        if (!(value instanceof Map)) {
            return value;
        }

        String delimiter = (String) config.getOrDefault("flattenDelimiter", ".");
        Map<String, Object> flattened = new HashMap<>();
        flattenMap((Map<String, Object>) value, "", delimiter, flattened);
        return flattened;
    }

    // Nest
    private Object applyNestCamel(Object value, Map<String, Object> config) {
        String nestPath = (String) config.get("nestPath");
        if (nestPath == null || nestPath.isEmpty()) {
            return value;
        }

        Map<String, Object> nested = new HashMap<>();
        setValueByPath(nested, nestPath, value);
        return nested;
    }

    // Helper methods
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

            // Handle array notation
            if (part.contains("[")) {
                String[] arrayParts = part.split("\\[");
                String key = arrayParts[0];
                String indexStr = arrayParts[1].replace("]", "");

                if (current instanceof Map) {
                    current = ((Map<String, Object>) current).get(key);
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

    private void setValueByPath(Map<String, Object> obj, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> current = obj;

        for (int i = 0; i < parts.length - 1; i++) {
            String part = parts[i];
            if (!current.containsKey(part)) {
                current.put(part, new HashMap<String, Object>());
            }
            current = (Map<String, Object>) current.get(part);
        }

        current.put(parts[parts.length - 1], value);
    }

    private void flattenMap(Map<String, Object> map, String prefix, String delimiter, Map<String, Object> result) {
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = prefix.isEmpty() ? entry.getKey() : prefix + delimiter + entry.getKey();
            Object value = entry.getValue();

            if (value instanceof Map) {
                flattenMap((Map<String, Object>) value, key, delimiter, result);
            } else {
                result.put(key, value);
            }
        }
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

