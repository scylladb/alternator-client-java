/*
 * Copyright ScyllaDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.scylladb.alternator.testinfra;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Verifies that normal JVM exit cleans the shared pool after its final use. */
public class TestClustersShutdownTest {
  @Rule public final TemporaryFolder temporary = new TemporaryFolder();

  @Test
  public void normalJvmExitRemovesSharedCluster() throws Exception {
    Path directory = temporary.getRoot().toPath();
    Path output = directory.resolve("child.log");
    Process child =
        new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty(
                    "surefire.test.class.path", System.getProperty("java.class.path")),
                ShutdownProbe.class.getName(),
                directory.toString())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      assertTrue("Cleanup probe did not exit", child.waitFor(20, TimeUnit.SECONDS));
      assertEquals(Files.readString(output), 0, child.exitValue());
      assertEquals("removed", Files.readString(directory.resolve("removed")));
    } finally {
      if (child.isAlive()) {
        child.destroyForcibly();
        child.waitFor(5, TimeUnit.SECONDS);
      }
    }
  }

  /** Separate process keeps this test from changing the test runner's shared CCM pool. */
  public static final class ShutdownProbe {
    static Path marker;
    static int provisions;

    public static void main(String[] args) throws Exception {
      Path directory = Paths.get(args[0]);
      marker = directory.resolve("removed");
      CcmProvisioner provisioner =
          new CcmProvisioner(directory, "/bin/true") {
            @Override
            PhysicalTestCluster provision(ClusterSpec spec, String instanceId, int ccmId) {
              provisions++;
              return new PhysicalTestCluster(
                  this,
                  instanceId,
                  ccmId,
                  directory.resolve(instanceId),
                  spec,
                  Collections.singletonList(
                      new TestClusterNode("node1", "127.0.1.1", "dc1", "RAC1")),
                  null,
                  null);
            }

            @Override
            boolean isHealthy(PhysicalTestCluster cluster) {
              return true;
            }

            @Override
            void remove(PhysicalTestCluster cluster) throws Exception {
              Files.writeString(marker, "removed");
            }
          };
      // Initialize TestClusters and its real shutdown hook before installing a fake pool.
      Field pool = TestClusters.class.getDeclaredField("sharedPool");
      pool.setAccessible(true);
      pool.set(null, new TestClusterPool(provisioner, 1, resources -> {}));
      useSharedCluster();
      useSharedCluster();
      assertFalse("Cluster removed before JVM shutdown", Files.exists(marker));
    }

    static void useSharedCluster() throws Exception {
      ClusterSpec spec =
          new ClusterSpec()
              .withTopology(ClusterTopology.singleDatacenter(1))
              .withTransports(AlternatorTransport.HTTP);
      try (ReusableClusterLease lease = TestClusters.acquireReusable(spec)) {
        assertEquals(1, lease.cluster().nodes().size());
        assertEquals("Repeated leases must reuse the live cluster", 1, provisions);
        assertFalse("Cluster removed between leases", Files.exists(marker));
      }
    }
  }
}
