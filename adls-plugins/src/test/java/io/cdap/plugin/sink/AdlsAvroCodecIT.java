/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.sink;

import org.apache.avro.Schema;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

/**
 * Verifies the packaged adls-plugins bundle JAR embeds the Avro compression codec JARs
 * (snappy-java and zstd-jni) in {@code lib/} without pulling Jetty back in, and that
 * Avro {@link org.apache.avro.file.DataFileWriter} compression for snappy and zstandard
 * succeeds inside an isolated bundle classloader.
 */
public class AdlsAvroCodecIT {

  private static final String TEST_SCHEMA_JSON =
    "{\"type\":\"record\",\"name\":\"TestRecord\","
      + "\"fields\":[{\"name\":\"payload\",\"type\":\"string\"}]}";

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testPackagedBundleContainsAvroCodecsWithoutJetty() throws Exception {
    File jarFile = resolvePluginJar();

    try (JarFile jar = new JarFile(jarFile)) {
      List<String> libEntries = Collections.list(jar.entries()).stream()
        .map(JarEntry::getName)
        .filter(name -> name.startsWith("lib/") && name.endsWith(".jar"))
        .collect(Collectors.toList());

      Assert.assertTrue("Expected lib/snappy-java-*.jar in " + jarFile.getName() + ", found: " + libEntries,
        libEntries.stream().anyMatch(name -> name.startsWith("lib/snappy-java-")));
      Assert.assertTrue("Expected lib/zstd-jni-*.jar in " + jarFile.getName() + ", found: " + libEntries,
        libEntries.stream().anyMatch(name -> name.startsWith("lib/zstd-jni-")));
      List<String> jettyEntries = libEntries.stream()
        .filter(name -> name.startsWith("lib/jetty-"))
        .collect(Collectors.toList());
      Assert.assertTrue("Expected no lib/jetty-*.jar in " + jarFile.getName() + ", found: " + jettyEntries,
        jettyEntries.isEmpty());
    }
  }

  @Test
  public void testSnappyCodecWriteInBundleClassLoader() throws Exception {
    verifyCodecWriteInBundleClassLoader("snappy", "org.xerial.snappy.Snappy",
                                        "adls-avro-snappy-codec-verification-payload");
  }

  @Test
  public void testZstandardCodecWriteInBundleClassLoader() throws Exception {
    verifyCodecWriteInBundleClassLoader("zstandard", "com.github.luben.zstd.Zstd",
                                        "adls-avro-zstandard-codec-verification-payload");
  }

  private void verifyCodecWriteInBundleClassLoader(String codecName, String codecClassName,
                                                   String payload) throws Exception {
    File bundleJar = resolvePluginJar();
    List<URL> urls = extractBundleLibJars(bundleJar);
    byte[] compressedAvro;

    // Delegate only to the JDK platform/ext classloader (plus org.slf4j.* provided by CDAP at runtime),
    // excluding Maven's test classpath and provided Hadoop dependencies.
    ClassLoader parent = new Slf4jDelegatingClassLoader(ClassLoader.getSystemClassLoader().getParent());
    try (URLClassLoader isolated = new URLClassLoader(urls.toArray(new URL[0]), parent)) {
      Class<?> schemaClass = isolated.loadClass("org.apache.avro.Schema");
      Class<?> parserClass = isolated.loadClass("org.apache.avro.Schema$Parser");
      Class<?> codecFactoryClass = isolated.loadClass("org.apache.avro.file.CodecFactory");
      Class<?> datumWriterClass = isolated.loadClass("org.apache.avro.io.DatumWriter");
      Class<?> genericDatumWriterClass = isolated.loadClass("org.apache.avro.generic.GenericDatumWriter");
      Class<?> dataFileWriterClass = isolated.loadClass("org.apache.avro.file.DataFileWriter");
      Class<?> genericRecordClass = isolated.loadClass("org.apache.avro.generic.GenericData$Record");

      Assert.assertSame(isolated, codecFactoryClass.getClassLoader());
      Assert.assertSame(isolated, isolated.loadClass(codecClassName).getClassLoader());

      Object parser = parserClass.getConstructor().newInstance();
      Object schema = parserClass.getMethod("parse", String.class).invoke(parser, TEST_SCHEMA_JSON);

      Object expected = genericRecordClass.getConstructor(schemaClass).newInstance(schema);
      genericRecordClass.getMethod("put", String.class, Object.class).invoke(expected, "payload", payload);

      ByteArrayOutputStream out = new ByteArrayOutputStream();
      Object datumWriter = genericDatumWriterClass.getConstructor(schemaClass).newInstance(schema);
      Object writer = dataFileWriterClass.getConstructor(datumWriterClass).newInstance(datumWriter);
      try {
        Object codec = codecFactoryClass.getMethod("fromString", String.class).invoke(null, codecName);
        dataFileWriterClass.getMethod("setCodec", codecFactoryClass).invoke(writer, codec);
        dataFileWriterClass.getMethod("create", schemaClass, OutputStream.class).invoke(writer, schema, out);
        dataFileWriterClass.getMethod("append", Object.class).invoke(writer, expected);
      } finally {
        dataFileWriterClass.getMethod("close").invoke(writer);
      }
      compressedAvro = out.toByteArray();
    }

    // Verify the Avro container written inside the isolated bundle classloader has the expected
    // codec header and decodes back to the written record.
    Schema schema = new Schema.Parser().parse(TEST_SCHEMA_JSON);
    try (DataFileReader<GenericRecord> reader = new DataFileReader<>(
      new SeekableByteArrayInput(compressedAvro), new GenericDatumReader<>(schema))) {
      Assert.assertEquals(codecName, reader.getMetaString("avro.codec"));
      Assert.assertTrue(reader.hasNext());
      GenericRecord actual = reader.next();
      Assert.assertEquals(payload, actual.get("payload").toString());
      Assert.assertFalse(reader.hasNext());
    }
  }

  private File resolvePluginJar() {
    String pluginJarPath = System.getProperty("plugin.jar");
    Assert.assertNotNull("Expected system property 'plugin.jar' to be set by maven-failsafe-plugin", pluginJarPath);
    File jarFile = new File(pluginJarPath);
    Assert.assertTrue("Expected packaged plugin JAR to exist: " + jarFile.getAbsolutePath(), jarFile.isFile());
    return jarFile;
  }

  private List<URL> extractBundleLibJars(File bundleJar) throws IOException {
    Path extractDir = temporaryFolder.newFolder("bundle-lib").toPath();
    List<URL> urls = new ArrayList<>();
    urls.add(bundleJar.toURI().toURL());

    try (JarFile jarFile = new JarFile(bundleJar)) {
      Enumeration<JarEntry> entries = jarFile.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        String name = entry.getName();
        if (entry.isDirectory() || !name.startsWith("lib/") || !name.endsWith(".jar")) {
          continue;
        }
        String fileName = name.substring("lib/".length());
        Path dest = extractDir.resolve(fileName);
        try (InputStream in = jarFile.getInputStream(entry)) {
          Files.copy(in, dest, StandardCopyOption.REPLACE_EXISTING);
        }
        urls.add(dest.toUri().toURL());
      }
    }

    return urls;
  }

  /**
   * Minimal parent classloader mirroring CDAP's runtime delegation of {@code org.slf4j.*}
   * while hiding the rest of the Maven test classpath.
   */
  private static final class Slf4jDelegatingClassLoader extends ClassLoader {
    Slf4jDelegatingClassLoader(ClassLoader parent) {
      super(parent);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (name.startsWith("org.slf4j.")) {
        return AdlsAvroCodecIT.class.getClassLoader().loadClass(name);
      }
      return super.loadClass(name, resolve);
    }
  }
}
