from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py


class BuildPy(build_py):
    def run(self):
        super().run()
        package = Path(self.build_lib) / "runnermeld_provider_base"
        self.copy_file("docs/cluster-provider-v1.json", str(package))


setup(cmdclass={"build_py": BuildPy})
