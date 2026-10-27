package com.bograh.streaming.gateway.dev;

import static org.assertj.core.api.Assertions.assertThat;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.Profile;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.core.env.Profiles;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;

/**
 * Fails the build if a dev-only bean can load outside the dev profile (spec §6.3, architecture spec §4.4).
 * Runs in the default profile.
 */
class DevProfileGuardTest extends GatewayTest {

  private static final String DEV_PACKAGE = "com.bograh.streaming.gateway.dev";

  @Autowired ApplicationContext context;

  @Test
  void devBeansDoNotLoadOutsideTheDevProfile() {
    assertThat(context.getBeansOfType(DevIdentityFilter.class)).isEmpty();
    assertThat(context.getBeansOfType(DevIdentityProperties.class)).isEmpty();
    assertThat(context.getBeanNamesForType(DevIdentityConfiguration.class)).isEmpty();
  }

  @Test
  void thePlayerIsNotServedOutsideTheDevProfile() {
    assertThat(context.containsBean("devPlayerRoutes")).isFalse();
    assertThat(context.getBeanNamesForType(DevPlayerConfiguration.class)).isEmpty();

    client.get().uri("/dev/player").exchange().expectStatus().isNotFound()
        .expectBody().returnResult();
  }

  /** Any component in the dev package must carry exactly @Profile("dev"), so a new one can't slip through. */
  @Test
  void everyDevComponentIsGuardedByTheDevProfile() {
    var scanner = new ClassPathScanningCandidateComponentProvider(false);
    scanner.addIncludeFilter(new AnnotationTypeFilter(Component.class));
    // The scanner evaluates @Profile itself. Accept every profile, so a component guarded by the wrong one
    // (say @Profile("local")) is found and fails below instead of being skipped.
    scanner.setEnvironment(new StandardEnvironment() {
      @Override
      public boolean acceptsProfiles(Profiles profiles) {
        return true;
      }

      @Override
      public boolean matchesProfiles(String... profileExpressions) {
        return true;
      }
    });

    List<Class<?>> components = scanner.findCandidateComponents(DEV_PACKAGE).stream()
        .map(BeanDefinition::getBeanClassName)
        .<Class<?>>map(name -> ClassUtils.resolveClassName(name, getClass().getClassLoader()))
        .toList();

    assertThat(components).contains(DevIdentityConfiguration.class, DevPlayerConfiguration.class);
    for (Class<?> type : components) {
      Profile profile = AnnotationUtils.findAnnotation(type, Profile.class);
      assertThat(profile).as("%s has @Profile", type.getName()).isNotNull();
      assertThat(profile.value()).as("%s profile", type.getName()).containsExactly("dev");
    }
  }
}
