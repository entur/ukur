/*
 * Licensed under the EUPL, Version 1.2 or – as soon they will be approved by
 * the European Commission - subsequent versions of the EUPL (the "Licence");
 * You may not use this work except in compliance with the Licence.
 * You may obtain a copy of the Licence at:
 *
 *  https://joinup.ec.europa.eu/software/page/eupl
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the Licence is distributed on an "AS IS" basis,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the Licence for the specific language governing permissions and
 * limitations under the Licence.
 */

package org.entur.ukur.camelroute;

import org.entur.ukur.App;
import org.entur.ukur.camelroute.testconfig.WiremockTestConfig;
import org.entur.ukur.service.ExtendedHazelcastService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Shuts down the Hazelcast instance of the application context, so it must not share context with other tests.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.MOCK, classes = App.class)
@TestPropertySource("classpath:application-polling.properties")
@DirtiesContext
public class LivenessRouteTest {

    @Autowired
    private WiremockTestConfig config;

    @Autowired
    private ExtendedHazelcastService hazelcastService;

    @Test
    public void notLiveAfterHazelcastHasShutDown() throws IOException {
        assertEquals(200, getLiveStatus());

        hazelcastService.getHazelcastInstance().getLifecycleService().terminate();

        assertEquals(500, getLiveStatus());
    }

    private int getLiveStatus() throws IOException {
        URI uri = URI.create("http://localhost:" + config.getRestPort() + "/internal/health/live");
        return ((HttpURLConnection) uri.toURL().openConnection()).getResponseCode();
    }
}
