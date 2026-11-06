"""Include the built Sonar JS workspace in the Python plugin wheel."""

from setuptools import setup
from deephaven.plugin.packaging import package_js

package_js("src/js", "src/deephaven/plot/sonar/_js")
setup(package_data={"deephaven.plot.sonar._js": ["**"]})
