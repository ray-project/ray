package io.ray.runtime;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Reads the job metadata injected by Ray's JobSupervisor into the driver environment. */
final class JobSubmissionConfig {
  private static final Logger LOGGER = LoggerFactory.getLogger(JobSubmissionConfig.class);
  private static final String JOB_CONFIG_ENV = "RAY_JOB_CONFIG_JSON_ENV_VAR";
  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  private JobSubmissionConfig() {}

  static Map<String, String> getMetadata() {
    return parseMetadata(System.getenv(JOB_CONFIG_ENV));
  }

  static Map<String, String> parseMetadata(String config) {
    if (config == null || config.trim().isEmpty()) {
      return Collections.emptyMap();
    }
    JsonNode root;
    try {
      root = MAPPER.readTree(config);
    } catch (IOException e) {
      // The JSON and the parser exception may contain credentials from runtime_env.
      LOGGER.warn("Ignoring invalid JSON in {}", JOB_CONFIG_ENV);
      return Collections.emptyMap();
    }

    // JobConfig.metadata is a string map. Preserve job_submission_id and user metadata.
    Map<String, String> metadata = new HashMap<>();
    root.path("metadata")
        .fields()
        .forEachRemaining(
            field -> {
              if (field.getValue().isTextual()) {
                metadata.put(field.getKey(), field.getValue().textValue());
              }
            });
    return metadata;
  }
}
