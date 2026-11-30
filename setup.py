from setuptools import setup, find_packages

setup(
    name="alice_dq_engine",
    version="1.0.0",
    packages=find_packages(where="."),
    description="Framework A.L.I.C.E. (Adaptive Logic for Ingestion and Continuous Evaluation) para Data Quality & DataOps.",
    long_description=open("README.md", encoding="utf-8").read(),
    long_description_content_type="text/markdown",
    author="Simone Pereira Pinto",
    author_email="simone.pereira.pinto@usp.br",
    url="https://github.com/PereiraSimone/estudo_de_caso_databricks_cnpj",
    install_requires=[
        "pyspark>=3.4.0,<3.6.0",
        "soda-core-spark-df==3.3.2",
        "pandas>=1.5.3,<2.2.0",
        "scikit-learn>=1.3.0",
        "pyyaml>=6.0",
    ],
    classifiers=[
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.10",
        "Operating System :: OS Independent",
        "Topic :: Scientific/Engineering :: Information Analysis",
    ],
    package_dir={"": "."},
    include_package_data=True,
    python_requires=">=3.9",
    zip_safe=False,
)