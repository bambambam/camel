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
package org.apache.camel.component.jms;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.infra.core.CamelContextExtension;
import org.apache.camel.test.infra.core.DefaultCamelContextExtension;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.jms.listener.AbstractMessageListenerContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the acknowledgeAfterListener option in CLIENT_ACKNOWLEDGE mode (CAMEL-28665).
 */
public class JmsAcknowledgeAfterListenerTest extends AbstractJMSTest {

    @Order(2)
    @RegisterExtension
    public static CamelContextExtension camelContextExtension = new DefaultCamelContextExtension();
    protected CamelContext context;
    protected ProducerTemplate template;

    private static final AtomicInteger DELIVERIES = new AtomicInteger();
    private static final CountDownLatch FIRST_DELIVERY = new CountDownLatch(1);
    private static final CountDownLatch SECOND_DELIVERY = new CountDownLatch(1);

    @Test
    void defaultAcknowledgeAfterListenerIsTrue() {
        JmsEndpoint endpoint = context.getEndpoint(
                "jms:queue:JmsAcknowledgeAfterListenerTest.default", JmsEndpoint.class);
        AbstractMessageListenerContainer container = endpoint.createMessageListenerContainer();

        assertThat(endpoint.getConfiguration().isAcknowledgeAfterListener()).isTrue();
        assertThat(endpoint.isAcknowledgeAfterListener()).isTrue();
        assertThat(container.isAcknowledgeAfterListener()).isTrue();
    }

    @Test
    void acknowledgeAfterListenerFalseSetsContainerOptionWithoutWarningForClientAck() {
        String uri
                = "jms:queue:JmsAcknowledgeAfterListenerTest.false?acknowledgementModeName=CLIENT_ACKNOWLEDGE&acknowledgeAfterListener=false";
        JmsConfigurationLogCaptor captor = new JmsConfigurationLogCaptor();
        Logger logger = (Logger) LogManager.getLogger(JmsConfiguration.class);
        logger.addAppender(captor);
        try {
            JmsEndpoint endpoint = context.getEndpoint(uri, JmsEndpoint.class);
            AbstractMessageListenerContainer container = endpoint.createMessageListenerContainer();

            assertThat(endpoint.getConfiguration().isAcknowledgeAfterListener()).isFalse();
            assertThat(endpoint.isAcknowledgeAfterListener()).isFalse();
            assertThat(container.isAcknowledgeAfterListener()).isFalse();
            assertThat(captor.warningsAbout("JmsAcknowledgeAfterListenerTest.false")).isEmpty();
        } finally {
            logger.removeAppender(captor);
            captor.stop();
        }
    }

    @Test
    void acknowledgeAfterListenerFalseWarnsForAutoAcknowledge() {
        String queue = "JmsAcknowledgeAfterListenerTest.auto";
        String uri = "jms:queue:" + queue + "?acknowledgeAfterListener=false";
        JmsConfigurationLogCaptor captor = new JmsConfigurationLogCaptor();
        Logger logger = (Logger) LogManager.getLogger(JmsConfiguration.class);
        logger.addAppender(captor);
        try {
            JmsEndpoint endpoint = context.getEndpoint(uri, JmsEndpoint.class);
            AbstractMessageListenerContainer container = endpoint.createMessageListenerContainer();

            assertThat(container.isAcknowledgeAfterListener()).isFalse();
            assertThat(captor.warningsAbout(queue))
                    .singleElement()
                    .asString()
                    .contains("acknowledgeAfterListener=false")
                    .contains("1");
        } finally {
            logger.removeAppender(captor);
            captor.stop();
        }
    }

    @Test
    void acknowledgeAfterListenerFalseWarnsForDupsOkAcknowledge() {
        String queue = "JmsAcknowledgeAfterListenerTest.dupsok";
        String uri = "jms:queue:" + queue + "?acknowledgementModeName=DUPS_OK_ACKNOWLEDGE&acknowledgeAfterListener=false";
        JmsConfigurationLogCaptor captor = new JmsConfigurationLogCaptor();
        Logger logger = (Logger) LogManager.getLogger(JmsConfiguration.class);
        logger.addAppender(captor);
        try {
            JmsEndpoint endpoint = context.getEndpoint(uri, JmsEndpoint.class);
            AbstractMessageListenerContainer container = endpoint.createMessageListenerContainer();

            assertThat(container.isAcknowledgeAfterListener()).isFalse();
            assertThat(captor.warningsAbout(queue))
                    .singleElement()
                    .asString()
                    .contains("acknowledgeAfterListener=false")
                    .contains("DUPS_OK_ACKNOWLEDGE");
        } finally {
            logger.removeAppender(captor);
            captor.stop();
        }
    }

    @Test
    void acknowledgeAfterListenerFalseDoesNotWarnForVendorIndividualAcknowledge() {
        String queue = "JmsAcknowledgeAfterListenerTest.individual";
        String uri = "jms:queue:" + queue + "?acknowledgementMode=4&acknowledgeAfterListener=false";
        JmsConfigurationLogCaptor captor = new JmsConfigurationLogCaptor();
        Logger logger = (Logger) LogManager.getLogger(JmsConfiguration.class);
        logger.addAppender(captor);
        try {
            JmsEndpoint endpoint = context.getEndpoint(uri, JmsEndpoint.class);
            AbstractMessageListenerContainer container = endpoint.createMessageListenerContainer();

            assertThat(container.isAcknowledgeAfterListener()).isFalse();
            assertThat(captor.warningsAbout(queue)).isEmpty();
        } finally {
            logger.removeAppender(captor);
            captor.stop();
        }
    }

    @Test
    void componentAcknowledgeAfterListenerFalsePropagatesToEndpoints() {
        JmsComponent component = context.getComponent("jms", JmsComponent.class);
        boolean previous = component.isAcknowledgeAfterListener();
        component.setAcknowledgeAfterListener(false);
        try {
            JmsEndpoint endpoint = context.getEndpoint(
                    "jms:queue:JmsAcknowledgeAfterListenerTest.component?acknowledgementModeName=CLIENT_ACKNOWLEDGE",
                    JmsEndpoint.class);
            AbstractMessageListenerContainer container = endpoint.createMessageListenerContainer();

            assertThat(endpoint.getConfiguration().isAcknowledgeAfterListener()).isFalse();
            assertThat(endpoint.isAcknowledgeAfterListener()).isFalse();
            assertThat(container.isAcknowledgeAfterListener()).isFalse();
        } finally {
            component.setAcknowledgeAfterListener(previous);
        }
    }

    @Test
    void acknowledgeAfterListenerFalseRejectsTransacted() {
        JmsEndpoint endpoint = context.getEndpoint(
                "jms:queue:JmsAcknowledgeAfterListenerTest.tx?transacted=true&acknowledgeAfterListener=false",
                JmsEndpoint.class);

        assertThatThrownBy(endpoint::createMessageListenerContainer)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("acknowledgeAfterListener")
                .hasMessageContaining("transacted");
    }

    @Test
    void acknowledgeAfterListenerFalseRejectsAsyncConsumer() {
        JmsEndpoint endpoint = context.getEndpoint(
                "jms:queue:JmsAcknowledgeAfterListenerTest.async?acknowledgementModeName=CLIENT_ACKNOWLEDGE&asyncConsumer=true&acknowledgeAfterListener=false",
                JmsEndpoint.class);

        assertThatThrownBy(endpoint::createMessageListenerContainer)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("acknowledgeAfterListener")
                .hasMessageContaining("asyncConsumer");
    }

    @Test
    void unacknowledgedMessageIsRedeliveredUntilRouteAcknowledges() throws Exception {
        MockEndpoint mock = context.getEndpoint("mock:result", MockEndpoint.class);
        mock.expectedBodiesReceived("hello", "hello");
        mock.setAssertPeriod(500);

        template.sendBody("jms:queue:JmsAcknowledgeAfterListenerTest", "hello");

        context.getRouteController().startRoute("manualAck");
        assertThat(FIRST_DELIVERY.await(10, TimeUnit.SECONDS)).isTrue();
        context.getRouteController().stopRoute("manualAck");

        context.getRouteController().startRoute("manualAck");
        assertThat(SECOND_DELIVERY.await(10, TimeUnit.SECONDS)).isTrue();
        context.getRouteController().stopRoute("manualAck");

        // After explicit acknowledgement on delivery 2, restarting should not redeliver.
        context.getRouteController().startRoute("manualAck");
        MockEndpoint.assertIsSatisfied(context);
        assertThat(DELIVERIES.get()).isEqualTo(2);
    }

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("jms:queue:JmsAcknowledgeAfterListenerTest?acknowledgementModeName=CLIENT_ACKNOWLEDGE&acknowledgeAfterListener=false")
                        .routeId("manualAck")
                        .autoStartup(false)
                        .process(exchange -> {
                            int attempt = DELIVERIES.incrementAndGet();
                            if (attempt == 1) {
                                FIRST_DELIVERY.countDown();
                            } else {
                                exchange.getMessage(JmsMessage.class).getJmsMessage().acknowledge();
                                SECOND_DELIVERY.countDown();
                            }
                        })
                        .to("mock:result");
            }
        };
    }

    @Override
    protected String getComponentName() {
        return "jms";
    }

    @Override
    public CamelContextExtension getCamelContextExtension() {
        return camelContextExtension;
    }

    @BeforeEach
    void setUpRequirements() {
        context = camelContextExtension.getContext();
        template = camelContextExtension.getProducerTemplate();
    }

    private static final class JmsConfigurationLogCaptor extends AbstractAppender {
        private final List<LogEvent> events = new CopyOnWriteArrayList<>();

        JmsConfigurationLogCaptor() {
            super("JmsAcknowledgeAfterListenerTestCaptor-" + System.nanoTime(), null, null, false, Property.EMPTY_ARRAY);
            start();
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }

        List<String> warningsAbout(String destination) {
            return events.stream()
                    .filter(e -> e.getLevel().isMoreSpecificThan(Level.WARN))
                    .map(e -> e.getMessage().getFormattedMessage())
                    .filter(m -> m.contains(destination))
                    .toList();
        }
    }
}
