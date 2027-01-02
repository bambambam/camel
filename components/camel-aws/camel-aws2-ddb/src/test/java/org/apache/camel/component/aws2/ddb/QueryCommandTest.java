/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.aws2.ddb;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ComparisonOperator;
import software.amazon.awssdk.services.dynamodb.model.Condition;
import software.amazon.awssdk.services.dynamodb.model.ConsumedCapacity;
import software.amazon.awssdk.services.dynamodb.model.ReturnConsumedCapacity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

public class QueryCommandTest {

    private QueryCommand command;
    private AmazonDDBClientMock ddbClient;
    private Ddb2Configuration configuration;
    private Exchange exchange;

    @BeforeEach
    public void setUp() {
        ddbClient = new AmazonDDBClientMock();
        configuration = new Ddb2Configuration();
        configuration.setTableName("DOMAIN1");
        exchange = new DefaultExchange(new DefaultCamelContext());
        command = new QueryCommand(ddbClient, configuration, exchange);
    }

    @Test
    public void execute() {

        Map<String, AttributeValue> startKey = new HashMap<>();
        startKey.put("1", AttributeValue.builder().s("startKey").build());

        List<String> attributeNames = Arrays.asList("attrNameOne", "attrNameTwo");
        exchange.getIn().setHeader(Ddb2Constants.ATTRIBUTE_NAMES, attributeNames);
        exchange.getIn().setHeader(Ddb2Constants.CONSISTENT_READ, true);
        exchange.getIn().setHeader(Ddb2Constants.START_KEY, startKey);
        exchange.getIn().setHeader(Ddb2Constants.LIMIT, 10);
        exchange.getIn().setHeader(Ddb2Constants.SCAN_INDEX_FORWARD, true);

        Map<String, Condition> keyConditions = new HashMap<>();
        Condition.Builder condition = Condition.builder().comparisonOperator(ComparisonOperator.GT.toString())
                .attributeValueList(AttributeValue.builder().n("1985").build());

        keyConditions.put("1", condition.build());

        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITIONS, keyConditions);

        command.execute();

        Map<String, AttributeValue> mapAssert = new HashMap<>();
        mapAssert.put("1", AttributeValue.builder().s("LAST_KEY").build());
        ConsumedCapacity consumed = (ConsumedCapacity) exchange.getIn().getHeader(Ddb2Constants.CONSUMED_CAPACITY);
        assertEquals(Integer.valueOf(1), exchange.getIn().getHeader(Ddb2Constants.COUNT, Integer.class));
        assertEquals(Double.valueOf(1.0), consumed.capacityUnits());
        assertEquals(mapAssert, exchange.getIn().getHeader(Ddb2Constants.LAST_EVALUATED_KEY, Map.class));
        assertEquals(keyConditions, exchange.getIn().getHeader(Ddb2Constants.KEY_CONDITIONS, Map.class));

        Map<?, ?> items = (Map<?, ?>) exchange.getIn().getHeader(Ddb2Constants.ITEMS, List.class).get(0);
        assertEquals(AttributeValue.builder().s("attrValue").build(), items.get("attrName"));
    }

    @Test
    public void executeAsksForConsumedCapacity() {
        command.execute();

        assertEquals(ReturnConsumedCapacity.TOTAL, ddbClient.queryRequest.returnConsumedCapacity());
    }

    @Test
    public void executeWithKeyConditions() {
        Map<String, Condition> keyConditions = keyConditions();
        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITIONS, keyConditions);

        command.execute();

        assertEquals(keyConditions, ddbClient.queryRequest.keyConditions());
        assertNull(ddbClient.queryRequest.keyConditionExpression());
    }

    @Test
    public void executeWithKeyConditionExpression() {
        Map<String, String> names = Map.of("#c", "customer");
        Map<String, AttributeValue> values = Map.of(":c", AttributeValue.fromS("Anna"), ":min", AttributeValue.fromN("10"));
        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITION_EXPRESSION, "#c = :c");
        exchange.getIn().setHeader(Ddb2Constants.FILTER_EXPRESSION, "total > :min");
        exchange.getIn().setHeader(Ddb2Constants.PROJECT_EXPRESSION, "id, total");
        exchange.getIn().setHeader(Ddb2Constants.FILTER_EXPRESSION_ATTRIBUTE_NAMES, names);
        exchange.getIn().setHeader(Ddb2Constants.FILTER_EXPRESSION_ATTRIBUTE_VALUES, values);

        command.execute();

        assertEquals("#c = :c", ddbClient.queryRequest.keyConditionExpression());
        assertEquals("total > :min", ddbClient.queryRequest.filterExpression());
        assertEquals("id, total", ddbClient.queryRequest.projectionExpression());
        assertEquals(names, ddbClient.queryRequest.expressionAttributeNames());
        assertEquals(values, ddbClient.queryRequest.expressionAttributeValues());
        // DynamoDB rejects these legacy parameters next to a key condition expression
        assertFalse(ddbClient.queryRequest.hasKeyConditions());
        assertFalse(ddbClient.queryRequest.hasAttributesToGet());
    }

    @Test
    public void keyConditionExpressionReplacesKeyConditions() {
        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITIONS, keyConditions());
        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITION_EXPRESSION, "customer = :c");

        command.execute();

        assertEquals("customer = :c", ddbClient.queryRequest.keyConditionExpression());
        assertFalse(ddbClient.queryRequest.hasKeyConditions());
    }

    @Test
    public void emptyKeyConditionExpressionKeepsKeyConditions() {
        Map<String, Condition> keyConditions = keyConditions();
        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITIONS, keyConditions);
        exchange.getIn().setHeader(Ddb2Constants.KEY_CONDITION_EXPRESSION, "");

        command.execute();

        assertEquals(keyConditions, ddbClient.queryRequest.keyConditions());
        assertNull(ddbClient.queryRequest.keyConditionExpression());
    }

    private static Map<String, Condition> keyConditions() {
        return Map.of("customer", Condition.builder().comparisonOperator(ComparisonOperator.EQ)
                .attributeValueList(AttributeValue.fromS("Anna")).build());
    }
}
