/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Command-line arguments: a command, {@code --name value} options, {@code --flag}s and positionals. */
final class Args {
  final String command;
  private final Map<String, String> options = new LinkedHashMap<>();
  private final List<String> positionals = new ArrayList<>();

  private Args(String command) {
    this.command = command;
  }

  static Args parse(String... argv) {
    Args args = new Args(argv.length == 0 ? "help" : argv[0]);
    for (int i = 1; i < argv.length; i++) {
      String a = argv[i];
      if (a.startsWith("--")) {
        String name = a.substring(2);
        int eq = name.indexOf('=');
        if (eq >= 0) {
          args.options.put(name.substring(0, eq), name.substring(eq + 1));
        } else if (i + 1 < argv.length && !argv[i + 1].startsWith("--")) {
          args.options.put(name, argv[++i]);
        } else {
          args.options.put(name, "true");
        }
      } else {
        args.positionals.add(a);
      }
    }
    return args;
  }

  boolean has(String name) {
    return options.containsKey(name);
  }

  boolean flag(String name) {
    return "true".equalsIgnoreCase(options.get(name));
  }

  String get(String name) {
    return options.get(name);
  }

  String get(String name, String fallback) {
    return options.getOrDefault(name, fallback);
  }

  String require(String name) {
    String v = options.get(name);
    if (v == null) {
      throw new UsageException("--" + name + " is required for '" + command + "'");
    }
    return v;
  }

  double number(String name, double fallback) {
    String v = options.get(name);
    return v == null ? fallback : Double.parseDouble(v);
  }

  /** Every {@code --catalog.<key> value} option, as catalog properties without the prefix. */
  Map<String, String> prefixed(String prefix) {
    Map<String, String> out = new LinkedHashMap<>();
    options.forEach(
        (k, v) -> {
          if (k.startsWith(prefix)) {
            out.put(k.substring(prefix.length()), v);
          }
        });
    return out;
  }

  List<String> positionals() {
    return positionals;
  }

  /** A mistake in the command line: printed with the usage, exit code 2. */
  static final class UsageException extends RuntimeException {
    UsageException(String message) {
      super(message);
    }
  }
}
