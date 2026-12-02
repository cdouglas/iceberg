/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.aws.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.apache.iceberg.io.AtomicOutputFile;
import org.junit.jupiter.api.Test;

public class TestS3Checksum {

  @Test
  public void checksumIsCrc32c() {
    S3Checksum checksum = new S3Checksum(AtomicOutputFile.Strategy.CAS);
    byte[] bytes = "123456789".getBytes(StandardCharsets.US_ASCII);
    checksum.update(bytes, 0, 4);
    checksum.update(bytes, 4, bytes.length - 4);

    // CRC-32C's check value (RFC 3720)
    assertThat(checksum.contentChecksumBytes())
        .containsExactly((byte) 0xE3, (byte) 0x06, (byte) 0x92, (byte) 0x83);
    assertThat(checksum.contentHeaderString()).isEqualTo("4waSgw==");
    assertThat(checksum.contentLength()).isEqualTo(9);
  }

  /**
   * An engine's class path may hold no commons-codec (Flink's lib/ with Iceberg's runtime jar and
   * cloud bundle does not), so a conditional write must not need it.
   */
  @Test
  public void checksumNeedsOnlyTheJdk() throws IOException {
    try (InputStream in = S3Checksum.class.getResourceAsStream("S3Checksum.class")) {
      String classFile = new String(in.readAllBytes(), StandardCharsets.ISO_8859_1);
      assertThat(classFile).doesNotContain("org/apache/commons/codec");
    }
  }
}
