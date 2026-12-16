package io.ray.runtime;

import java.util.Collections;
import java.util.Map;
import org.testng.Assert;
import org.testng.annotations.Test;

public class JobSubmissionConfigTest {

  @Test
  public void testSubmissionMetadata() {
    String config =
        "{\"runtime_env\":{\"env_vars\":{\"EXAMPLE\":\"ignored\"}},"
            + "\"metadata\":{\"job_submission_id\":\"test-123\",\"job_name\":\"test\",\"team\":\"data\"}}";
    Map<String, String> metadata = JobSubmissionConfig.parseMetadata(config);
    Assert.assertEquals(metadata.size(), 3);
    Assert.assertEquals(metadata.get("job_submission_id"), "test-123");
    Assert.assertEquals(metadata.get("job_name"), "test");
    Assert.assertEquals(metadata.get("team"), "data");
  }

  @Test
  public void testNoSubmissionMetadata() {
    Assert.assertTrue(JobSubmissionConfig.parseMetadata(null).isEmpty());
    Assert.assertTrue(JobSubmissionConfig.parseMetadata("").isEmpty());
    Assert.assertTrue(JobSubmissionConfig.parseMetadata("{\"runtime_env\":{}}").isEmpty());
  }

  @Test
  public void testMalformedConfig() {
    Assert.assertTrue(JobSubmissionConfig.parseMetadata("{").isEmpty());
    Assert.assertTrue(
        JobSubmissionConfig.parseMetadata("{\"metadata\":{\"team\":\"data\"}} {}").isEmpty());
    Assert.assertTrue(JobSubmissionConfig.parseMetadata("{\"metadata\":null}").isEmpty());
    Assert.assertTrue(JobSubmissionConfig.parseMetadata("{\"metadata\":[]}").isEmpty());
    Assert.assertEquals(
        JobSubmissionConfig.parseMetadata(
            "{\"metadata\":{\"job_submission_id\":\"test-123\",\"bad\":{},\"other\":null}}"),
        Collections.singletonMap("job_submission_id", "test-123"));
  }
}
