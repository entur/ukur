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

package org.entur.ukur.service;

import com.hazelcast.config.MapConfig;
import com.hazelcast.map.IMap;
import org.entur.ukur.setup.UkurConfiguration;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

public class ExtendedHazelcastServiceTest {

    @Test
    public void testGetNodeNumber() {

        UkurConfiguration cfg = mock(UkurConfiguration.class);
        ExtendedHazelcastService service = new ExtendedHazelcastService(new ExtendedKubernetesService(cfg), cfg);
        service.init();

        service.sharedProperties().put(ExtendedHazelcastService.NODENUMBER_PREFIX+"somenode", "node0");
        service.sharedProperties().put(ExtendedHazelcastService.NODENUMBER_PREFIX+"someothernode", "node1");

        String myNodeName = service.getMyNodeName();
        assertEquals("node0", myNodeName);

        assertNull(service.sharedProperties().get(ExtendedHazelcastService.NODENUMBER_PREFIX+"somenode"));
        assertNull(service.sharedProperties().get(ExtendedHazelcastService.NODENUMBER_PREFIX+"someothernode"));
    }

    @Test
    public void messageChecksumsExpireAfter24Hours() {
        ExtendedHazelcastService service = createService();
        try {
            IMap<String, String> checksums = service.getHazelcastInstance().getMap("ukur.messageChecksum");
            checksums.put("key", "checksum");

            assertEquals(Duration.ofHours(24).toMillis(), checksums.getEntryView("key").getTtl());
        } finally {
            service.shutdown();
        }
    }

    @Test
    public void messageChecksumsKeepTheBackupSettingsOfTheOtherMaps() {
        ExtendedHazelcastService service = createService();
        try {
            MapConfig config = service.getHazelcastInstance().getConfig().findMapConfig("ukur.messageChecksum");

            assertEquals(2, config.getBackupCount());
            assertTrue(config.isReadBackupData());
        } finally {
            service.shutdown();
        }
    }

    private ExtendedHazelcastService createService() {
        UkurConfiguration cfg = mock(UkurConfiguration.class);
        ExtendedHazelcastService service = new ExtendedHazelcastService(new ExtendedKubernetesService(cfg), cfg);
        service.init();
        return service;
    }

}
