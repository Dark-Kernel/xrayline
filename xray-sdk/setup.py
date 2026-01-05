from setuptools import setup, find_packages

setup(
    name="xray-sdk",
    version="0.1.0",
    packages=find_packages(),
    install_requires=[
        "requests",
    ],
    author="Your Name",
    author_email="your.email@example.com",
    description="A minimalist X-Ray SDK for debugging multi-step systems.",
    long_description=open('README.md').read(),
    long_description_content_type="text/markdown",
    url="https://github.com/your-repo/xray-take-home",
)
