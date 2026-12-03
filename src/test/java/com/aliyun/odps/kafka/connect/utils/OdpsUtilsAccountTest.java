package com.aliyun.odps.kafka.connect.utils;

import static com.aliyun.odps.kafka.connect.ConfigParameter.ACCESS_ID;
import static com.aliyun.odps.kafka.connect.ConfigParameter.ACCESS_KEY;
import static com.aliyun.odps.kafka.connect.ConfigParameter.ACCOUNT_TYPE;
import static com.aliyun.odps.kafka.connect.ConfigParameter.ASSUME_ROLE_ARN;
import static com.aliyun.odps.kafka.connect.ConfigParameter.MAXCOMPUTE_ENDPOINT;
import static com.aliyun.odps.kafka.connect.ConfigParameter.MAXCOMPUTE_PROJECT;
import static com.aliyun.odps.kafka.connect.ConfigParameter.MAXCOMPUTE_TABLE;
import static com.aliyun.odps.kafka.connect.ConfigParameter.STS_ENDPOINT;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.HashMap;
import java.util.Map;

import com.aliyun.credentials.exception.CredentialException;
import com.aliyun.credentials.provider.AlibabaCloudCredentialsProvider;
import com.aliyun.credentials.provider.RamRoleArnCredentialProvider;
import com.aliyun.odps.account.AklessAccount;
import com.aliyun.odps.account.AliyunAccount;
import com.aliyun.odps.kafka.connect.ConnectorConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * account_type -> MaxCompute account 的选择：不读云凭据、不访问阿里云，属于 PR 门禁的 unit 档。
 *
 * <p>AKLESS 的默认凭据链第一个来源是 JVM 系统属性，这里用它代替 RRSA 注入的环境变量，
 * 不受运行机器上环境变量的影响。
 */
public class OdpsUtilsAccountTest {

  private static final String SYS_AK = "alibabacloud.accessKeyId";
  private static final String SYS_SK = "alibabacloud.accessKeySecret";
  private static final String ROLE_ARN = "acs:ram::1234567890:role/maxcompute-writer";

  private String savedAk;
  private String savedSk;

  @Before
  public void setUp() {
    savedAk = System.getProperty(SYS_AK);
    savedSk = System.getProperty(SYS_SK);
    System.setProperty(SYS_AK, "chain-ak");
    System.setProperty(SYS_SK, "chain-sk");
  }

  @After
  public void tearDown() {
    restore(SYS_AK, savedAk);
    restore(SYS_SK, savedSk);
  }

  private static void restore(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }

  private static Map<String, String> config(String accountType) {
    Map<String, String> props = new HashMap<String, String>();
    props.put(MAXCOMPUTE_ENDPOINT.getName(), "http://service.example.com/api");
    props.put(MAXCOMPUTE_PROJECT.getName(), "project_placeholder");
    props.put(MAXCOMPUTE_TABLE.getName(), "table_placeholder");
    props.put(ACCESS_ID.getName(), "placeholder-id");
    props.put(ACCESS_KEY.getName(), "placeholder-key");
    props.put(ACCOUNT_TYPE.getName(), accountType);
    return props;
  }

  @Test
  public void aliyunAndStsAreUnchanged() {
    Assert.assertTrue(OdpsUtils.getOdps(new ConnectorConfig(config("ALIYUN"))).getAccount()
                          instanceof AliyunAccount);
    // StsCredentialsProvider 懒加载，构造 account 不会去调 STS
    Assert.assertTrue(OdpsUtils.getOdps(new ConnectorConfig(config("STS"))).getAccount()
                          instanceof AklessAccount);
  }

  @Test
  public void aklessUsesTheDefaultCredentialsChain() {
    // 以前 AKLESS 不在 SDK 的 AccountProvider 里，这里会抛 IllegalArgumentException
    ConnectorConfig config = new ConnectorConfig(config("akless"));
    Assert.assertTrue(OdpsUtils.getOdps(config).getAccount() instanceof AklessAccount);

    AlibabaCloudCredentialsProvider provider = OdpsUtils.getAklessCredentialsProvider(config);
    Assert.assertFalse(provider instanceof RamRoleArnCredentialProvider);
    Assert.assertEquals("chain-ak", provider.getCredentials().getAccessKeyId());
    Assert.assertEquals("chain-sk", provider.getCredentials().getAccessKeySecret());
  }

  @Test
  public void aklessAssumesTheConfiguredRole() {
    Map<String, String> props = config("AKLESS");
    props.put(ASSUME_ROLE_ARN.getName(), ROLE_ARN);
    props.put(STS_ENDPOINT.getName(), "sts-vpc.cn-shanghai.aliyuncs.com");

    AlibabaCloudCredentialsProvider provider = OdpsUtils.getAklessCredentialsProvider(new ConnectorConfig(props));
    Assert.assertTrue(provider instanceof RamRoleArnCredentialProvider);
    RamRoleArnCredentialProvider assumeRole = (RamRoleArnCredentialProvider) provider;
    Assert.assertEquals(ROLE_ARN, assumeRole.getRoleArn());
    Assert.assertEquals("sts-vpc.cn-shanghai.aliyuncs.com", assumeRole.getSTSEndpoint());
    Assert.assertEquals("kafka-connect-maxcompute", assumeRole.getRoleSessionName());
  }

  @Test
  public void aklessAssumeRoleCallsTheConfiguredStsEndpoint() throws IOException {
    // STS 只走 https，单测不伪造应答：指向本机一个已关闭的端口，确认取凭据时确实去调了 AssumeRole
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      closedPort = socket.getLocalPort();
    }
    Map<String, String> props = config("AKLESS");
    props.put(ASSUME_ROLE_ARN.getName(), ROLE_ARN);
    props.put(STS_ENDPOINT.getName(), "127.0.0.1:" + closedPort);

    try {
      OdpsUtils.getAklessCredentialsProvider(new ConnectorConfig(props)).getCredentials();
      Assert.fail("STS 不可达时取凭据必须失败");
    } catch (CredentialException expected) {
      Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("RamRoleArn"));
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void unknownAccountTypeIsRejected() {
    OdpsUtils.getOdps(new ConnectorConfig(config("TAOBAO")));
  }
}
