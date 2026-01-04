# 附录

软件安装

要运行代码笔记本并跟随 *Python 和 Dask 数据科学* 中的示例，你应该在你的系统上安装以下软件：

+   Python 2.7.14 或更高版本或 Python 3.6.5 或更高版本（强烈推荐 Python 3.6.5 或更高版本）

+   以下 Python 包：

+   IPython

+   Jupyter

+   Dask（版本 1.0.0 或更高）

+   Dask ML

+   NLTK

+   Holoviews

+   Geoviews

+   Graphviz

+   Pandas

+   NumPy

+   Matplotlib

+   Seaborn

+   Bokeh

+   PyArrow

+   SQLAlchemy

+   Dill

下载免费的 Python 发行版 Anaconda 是安装和维护所有必需 Python 包的最简单方法，可在 [www.anaconda.com/download](http://www.anaconda.com/download) 获取。Anaconda 发行版适用于 Windows、macOS 和大多数主要的 Linux 发行版。如果你已经安装了 Anaconda，所有必需的包都将包含在安装程序中，除了 graphviz 和 pyarrow。要安装 graphviz 和 pyarrow，请按照 A.1 节中的说明操作。否则，如果你希望从头开始安装所有包，请按照 A.2 节中的说明操作。

## 使用 Anaconda 安装附加包

如果你已经安装了 Anaconda 发行版，你需要安装 graphviz 和 pyarrow。如果你为与示例一起工作专门设置了虚拟环境，确保在运行安装命令之前激活它。打开命令提示符或终端窗口并输入以下命令。

列表 A.1 安装 graphviz 和 pyarrow

```
conda install -c conda-forge pyarrow
conda install -c conda-forge dill
conda install graphviz
conda install python-graphviz 
```

就这些！你现在已经准备好运行示例笔记本了。

## 不使用 Anaconda 安装包

如果你更喜欢不使用 Anaconda 这样的发行版来安装包，你可以使用 pip 来这样做。然而，强烈建议使用 Anaconda，因为当你从 pip 构建包时可能会遇到一些编译器/运行时依赖问题（例如，NumPy 历史上需要 FORTRAN 编译器来构建）。要获取适当的包，请在命令提示符或终端窗口中运行以下命令。

列表 A.2 使用 pip 从源安装包

```
pip install ipython jupyter dask graphviz python-graphviz pandas numpy matplotlib seaborn bokeh pyarrow sqlalchemy holoviews geoviews dask-ml nltk dill 
```

安装完成后，你应该能够启动 Jupyter Notebook 服务器并运行所有示例笔记本。

## 启动 Jupyter Notebook 服务器

你可以通过打开终端或命令提示符并输入 `jupyter notebook` 来启动 Jupyter Notebook 服务器以运行附带的代码笔记本，然后按 Enter。几秒钟后，你的默认网页浏览器应该会打开并自动导航到 Jupyter 主页。确保你在工作时保持终端窗口打开，因为关闭窗口将导致笔记本服务器终止。

## 配置 NLTK

对于第九章和第十章的示例，你需要下载一些额外的 NLTK 数据。为此，请在你的终端窗口中运行以下命令。

列表 A.3 下载 NLTK 数据

```
python -m nltk.downloader all 
```

如果遇到问题，请尝试以提升权限的方式运行该命令（在 Unix/Linux/MacOS 系统上使用 `sudo`，或在 Windows 中以管理员身份运行命令提示符）。运行此命令后，您就可以开始使用 NLTK 了。
