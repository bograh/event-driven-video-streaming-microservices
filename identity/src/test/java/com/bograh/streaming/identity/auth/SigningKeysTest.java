package com.bograh.streaming.identity.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWSAlgorithm;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.FileSystemResource;

class SigningKeysTest {

  @Test
  void loadsTheDevKeyWithItsKeyId() {
    var key = SigningKeys.load(new FileSystemResource("../deploy/compose/identity/dev-signing-key.pem"), "dev-1");

    assertThat(key.getKeyID()).isEqualTo("dev-1");
    assertThat(key.isPrivate()).isTrue();
    assertThat(key.getAlgorithm()).isEqualTo(JWSAlgorithm.RS256);
    assertThat(key.toPublicJWK().isPrivate()).isFalse();
  }

  @Test
  void rejectsAKeyThatIsNotPkcs8() {
    assertThatThrownBy(() -> SigningKeys.parse("-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----", "k"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("PKCS#8");
  }
}
