# 第三部分

扩展和部署 Dask

在第三部分，我们通过涵盖一些高级主题来完善对 Dask 的探索：非结构化数据、机器学习和将 Dask 部署到云。这些是很好的结束话题，因为现在你应该对 Dask 模式相当熟悉了。再次强调，所有章节都基于现实世界的数据集和你在任何数据科学项目中可能遇到的标准任务。

第九章讨论了如何使用 Dask Bags——标准 Python Lists 的并行化实现——和 Dask Arrays——NumPy Arrays 的并行化实现——来处理更复杂、非结构化的数据集。我们将涵盖一些高级集合主题，如通过解析存储在 JSON 格式的文本数据来映射、折叠和归约。

第十章演示了如何使用 Dask ML API 来构建并行化的 scikit-learn 模型。这对于从大型数据集中构建模型非常有用，其中训练时间可能很长，将工作扩展到多台不同的机器上可以有效地加快训练过程。

最后但同样重要的是，第十一章涵盖了两个主题：如何使用 Docker 和 AWS 在云中运行 Dask，以及如何在集群模式下运行 Dask。本章逐步介绍了 AWS 环境的配置，然后演示了在集群中执行和监控前几章中引入的代码是多么简单。

# 9

使用 Bags 和 Arrays 进行操作

**本章内容涵盖**

+   使用 Bags 读取、转换和分析非结构化数据

+   从 Bags 创建 Arrays 和 DataFrames

+   从 Bags 中提取和过滤数据

+   使用 fold 和 reduce 函数组合和分组 Bags 的元素

+   使用 NLTK（自然语言工具包）与 Bags 结合进行大型文本数据集的文本挖掘

这本书的大部分内容集中在使用 DataFrames 分析结构化数据上，但如果不提及 Dask 的另外两个高级 API：Bags 和 Arrays，我们的探索就不会完整。当你的数据不适合整齐地放入表格模型中时，Bags 和 Arrays 提供了额外的灵活性。DataFrames 仅限于两个维度（行和列），但 Arrays 可以有更多维度。Array API 还为某些线性代数、高级数学和统计操作提供了额外的功能。然而，通过使用 DataFrames 已经涵盖的大部分内容也适用于使用 Arrays——正如 Pandas 和 NumPy 有很多相似之处。实际上，你可能还记得第一章中提到的 Dask DataFrames 是并行化的 Pandas DataFrames，而 Dask Arrays 是并行化的 NumPy 数组。

与其他 Dask 数据结构不同，Bags 非常强大且灵活，因为它们是并行化的通用集合，最像 Python 内置的 List 对象。与具有预定形状和数据类型的 Arrays 和 DataFrames 不同，Bags 可以持有任何 Python 对象，无论是自定义类还是内置类型。这使得包含非常复杂的数据结构，如原始文本或嵌套 JSON 数据，并且可以轻松地导航它们。

与非结构化数据一起工作正在成为数据科学家越来越常见的做法，尤其是那些独立工作或在小型团队中没有专门数据工程师的数据科学家。以下是一个例子。

![c09_01.eps](img/c09_01.png)

图 9.1 结构化和非结构化数据的一个比较示例

在图 9.1 中，数据以两种不同的方式呈现：上半部分展示了以行和列形式组织的结构化数据的产品评论示例，下半部分展示了原始的评论文本作为非结构化数据。如果我们只关心客户的名字、他们购买的产品以及他们是否满意，结构化数据可以让我们一目了然地获得这些信息，没有任何歧义。客户名字列中的每个值始终是客户的名字。相反，原始文本的长度、写作风格和自由形式特性使得难以确定哪些数据与分析相关，需要某种形式的解析和解释来提取相关数据。在第一篇评论中，评论者的名字（玛丽）是评论的第四个单词。然而，第二位评论者将他的名字（鲍勃）放在了他的评论的末尾。这些不一致性使得使用像 DataFrame 或 Array 这样的刚性数据结构来组织信息变得困难。相反，Bags 的灵活性在这里得到了很好的体现：与 DataFrame 或 Array 总是具有固定数量的列不同，Bag 可以包含字符串、列表或任何其他可变长度的元素。

事实上，涉及处理非结构化数据的典型用例来自分析从网络 API 抓取的文本数据，例如产品评论、Twitter 上的推文或 Yelp 和 Google 评论等服务提供的评分。因此，我们将通过一个使用 Bags 解析和准备非结构化文本数据的示例；然后我们将探讨如何从 Bags 映射和推导出结构化数据到 Arrays。

![c09_02.eps](img/c09_02.png)

图 9.2 使用 Python 和 Dask 进行数据科学的流程

图 9.2 是我们熟悉的流程图，但它可能有点令人惊讶，因为我们已经退回到前三个任务！由于我们是从一个新的问题和数据集开始，而不是从第八章继续前进，我们将重新审视工作流程的前三个要素，这次的重点是非结构化数据。在第四章和第五章中介绍的概念很多是相同的，但我们将探讨当数据不是以 CSV 等表格格式出现时，如何技术上实现相同的结果。

作为本章的激励示例，我们将查看由斯坦福大学网络分析项目收集的来自 Amazon.com 的一组产品评论。您可以从这里下载数据：[`goo.gl/yDQgfH`](https://goo.gl/yDQgfH)。要了解更多关于数据集是如何创建的信息，请参阅 McAuley 和 Leskovec 的论文“从业余爱好者到鉴赏家：通过在线评论建模用户专业知识的演变”（斯坦福，2013 年）。

## 9.1 使用 Bags 读取和解析非结构化数据

在您下载数据后，您需要做的第一件事是正确读取和解析数据，这样您就可以轻松地操作它。我们将首先介绍的场景是

使用 Amazon Fine Foods Reviews 数据集，确定其格式并将数据解析为字典的 Bag。

这个特定的数据集是一个纯文本文件。您可以用任何文本编辑器打开它，并开始理解文件的布局。Bag API 提供了一些方便的方法来读取文本文件。除了纯文本，Bag API 还配备了读取 Apache Avro 格式文件的能力，这是一种流行的 JSON 数据的二进制格式，通常以文件扩展名.avro 表示。用于读取纯文本文件的函数是`read_text`，它只有几个参数。在其最简单形式中，它只需要一个文件名。如果您想将多个文件读入一个 Bag 中，您可以传递一个文件名列表或一个包含通配符（如*.txt）的字符串。在这种情况下，文件名列表中的所有文件应该具有相同类型的信息；例如，随着时间的推移收集的日志数据，其中每个文件代表一天的事件记录。`read_text`函数还原生支持大多数压缩方案（如 GZip 和 BZip），因此您可以将数据压缩在磁盘上。在某些情况下，将数据压缩在磁盘上可以通过减少机器的输入/输出子系统负载来提供显著的性能提升，所以这通常是一个好主意。让我们看看`read_text`函数将产生什么。

列表 9.1 将文本数据读入 Bag

```
import dask.bag as bag
import os

os.chdir('/Users/jesse/Documents')
raw_data = bag.read_text('foods.txt')
raw_data

# Produces the following output:
# dask.bag<bag-fro..., npartitions=1> 
```

如你所期望的，`read_text`操作会产生一个惰性对象，它只有在实际上对其执行计算类型操作时才会被评估。Bag 的元数据表明它将整个数据读作一个分区。由于这个文件的大小相当小，这可能没问题。然而，如果我们想手动增加并行性，`read_text`还接受一个可选的`blocksize`参数，允许你指定每个分区的大小（以字节为单位）。例如，要将大约 400 MB 的文件分成四个分区，我们可以指定一个 100,000,000 字节的 blocksize，这相当于 100 MB。这将导致 Dask 将文件分成四个分区。

### 9.1.1 从 Bag 中选择和查看数据

现在我们已经从数据中创建了一个 Bag，让我们看看数据看起来是什么样子。`take`方法允许我们查看 Bag 中的小部分项目，就像`head`方法允许我们对 DataFrames 做同样的操作。只需指定你想要查看的项目数量，Dask 就会打印出结果。

列表 9.2 查看 Bag 中的项目

```
raw_data.take(10)

# Produces the following output:
'''('product/productId: B001E4KFG0\n',
 'review/userId: A3SGXH7AUHU8GW\n',
 'review/profileName: delmartian\n',
 'review/helpfulness: 1/1\n',
 'review/score: 5.0\n',
 'review/time: 1303862400\n',
 'review/summary: Good Quality Dog Food\n',
 'review/text: I have bought several of the Vitality canned dog food products and have found them all to be of good quality. The product looks more like a stew than a processed meat and it smells better. My Labrador is finicky and she appreciates this product better than  most.\n',
 '\n',
 'product/productId: B00813GRG4\n')''' 
```

如从列表 9.2 的结果中可以看出，Bag 中的每个元素当前代表文件中的一行。然而，这种结构将证明对我们的分析是有问题的。一些元素之间存在明显的关联。例如，显示的`review/score`元素是前一个产品 ID（`B001E4KFG0`）的评论评分。但由于这些元素在结构上没有关联，很难进行像计算项目`B001E4KFG0`的平均评论评分这样的操作。因此，我们应该通过将关联的元素组合成一个单一对象来给这些数据添加一些结构。

### 9.1.2 常见解析问题和解决方法

在处理文本数据时，一个常见的问题是要确保数据是以与写入时相同的字符编码进行读取的。字符编码用于将存储为二进制的原始数据映射成我们人类可以识别的符号。例如，大写字母`J`使用 UTF-8 编码表示为`01001010`。如果你使用 UTF-8 编码在文本编辑器中打开一个文本文件进行解码，文件中遇到的每个`01001010`都会在显示到屏幕上之前被翻译成`J`。

使用正确的字符编码确保数据将被正确读取，你不会看到任何乱码文本。默认情况下，`read_text`函数假定数据使用 UTF-8 编码。由于 Bag 本质上是惰性的，这个假设的验证不是提前进行的，这意味着只有在你对整个数据集执行函数时才会发现问题。例如，如果我们想计算 Bag 中的项目数量，我们可以使用`count`函数。

列表 9.3 在计数 Bag 中的项目时暴露编码错误

```
raw_data.count().compute()

# Raises the following exception:
# UnicodeDecodeError: 'utf-8' codec can't decode byte 0xce in position 2620: invalid continuation byte 
```

与 DataFrame API 中的 `count` 函数看起来完全相同的 `count` 函数会引发 UnicodeDecodeError 异常。这告诉我们，文件可能不是以 UTF-8 编码的，因为它无法被解析。这些问题通常会在文本使用任何在英语字母表中未使用的字符（如重音符号、汉字、平假名和阿拉伯字母）时出现。如果你能够询问文件的制作者使用了哪种编码，你可以简单地使用 `encoding` 参数将编码添加到 `read_text` 函数中。如果你无法找出文件保存的编码，就需要进行一些试错来确定使用哪种编码。一个好的起点是尝试 `cp1252` 编码，这是 Windows 使用的标准编码。实际上，这个示例数据集就是使用 `cp1252` 编码的，因此我们可以修改 `read_text` 函数以使用 `cp1252` 并再次尝试我们的 `count` 操作。

列表 9.4 修改 `read_text` 函数的编码

```
raw_data = bag.read_text('foods.txt', encoding='cp1252')
raw_data.count().compute()

# Produces the following output:
# 5116093 
```

这次，文件能够被完全解析，并且我们得知文件包含 5.11 百万行。

### 9.1.3 使用分隔符进行工作

解决了编码问题后，让我们看看我们如何添加所需的结构来将每条评论的属性分组在一起。由于我们正在处理的文件只是一个长字符串的文本数据，我们可以寻找文本中的模式，这些模式可能有助于将文本划分为逻辑块。图 9.3 #figure9.3 展示了一些关于文本中一些有用模式的提示。

![c09_03.eps](img/c09_03.png)

图 9.3 一个模式使我们能够将文本分割成单个评论。

在这个特定的例子中，数据集的作者在每个审查之间放置了两个换行符（显示为`\n`）。我们可以使用这个模式作为分隔符来分割文本，其中每个文本块包含审查的所有属性，例如产品 ID、评分、审查文本等。我们将需要手动使用 Python 标准库中的某些函数来解析文本文件。然而，我们想要避免的是为了完成这项工作而将整个文件读入内存。尽管这个文件可以轻松地放入内存，但一旦开始处理超出你机器限制的数据集，这种读取整个文件到内存的方法将无法工作（而且这还会违背并行化的整个目的！）。因此，我们将使用 Python 的文件迭代器一次流式传输文件的一小部分，在缓冲区中搜索我们想要的分隔符，标记文件中审查开始和结束的位置，然后移动缓冲区以找到下一个审查的位置。最终，我们将得到一个包含指向每个审查开始和结束位置的指针的延迟对象列表，这些对象可以进一步解析为键值对字典。从开始到结束的完整过程在图 9.4 中的流程图中概述。

![c09_04.eps](img/c09_04.png)

图 9.4 使用 Dask Delayed 实现的定制文本解析算法

首先，我们将定义一个函数，用于在文件的一部分中搜索指定的分隔符。使用 Python 的文件句柄系统，可以从文件的特定字节位置开始流式传输数据，并停止在特定的字节位置。例如，文件的开始是字节 0。下一个字符是字节 1，以此类推。我们不必将整个文件加载到内存中，可以一次加载一块。例如，我们可以从字节 5000 开始加载 1000 字节的数据。我们将 1000 字节的数据加载到内存中的空间称为*缓冲区*。我们可以*解码*缓冲区，从原始字节到字符串对象，然后使用 Python 中所有可用的字符串操作函数，例如`find`、`strip`、`split`等。而且，由于在这个例子中缓冲区空间只有 1000 字节，这大约就是我们将使用的所有内存。

我们需要一个函数来

1.  接受一个文件句柄、起始位置（例如字节 5000）和缓冲区大小。

1.  然后将数据读入缓冲区并搜索缓冲区中的分隔符。

1.  如果找到了，它应该返回分隔符相对于起始位置的位置。

1.  然而，我们还需要应对可能出现的审查内容比我们的缓冲区大小还要长的情况，这会导致无法找到分隔符。

1.  如果发生这种情况，代码应该通过一次又一次地读取下一个 1000 字节来不断扩展缓冲区的搜索空间，直到找到分隔符。

这里有一个将执行此操作的函数。

列表 9.5 查找文件句柄中分隔符下一个出现位置的函数

```
from dask.delayed import delayed

def get_next_part(file, start_index, span_index=0, blocksize=1000):
 file.seek(start_index)    ①  
 buffer = file.read(blocksize + span_index).decode('cp1252')    ②  
    delimiter_position = buffer.find('\n\n')
 if delimiter_position == -1:    ③  
        return get_next_part(file, start_index, span_index + blocksize)
    else:
        file.seek(start_index)
        return start_index, delimiter_position 
```

给定一个文件句柄和起始位置，此函数将找到分隔符的下一个出现位置。如果在当前缓冲区中没有找到分隔符，将发生递归函数调用。这会将当前缓冲区大小添加到`span_index`参数中。这就是如果分隔符搜索失败，窗口如何继续扩展的原因。第一次调用该函数时，`span_index`将为 0。默认`blocksize`为 1000，这意味着函数将读取起始位置之后的下一个 1000 个字节（1000 `blocksize` + 0 `span_index`）。如果查找失败，函数将在将`span_index`增加 1000 之后再次调用。然后它将尝试在起始位置之后的下一个 2000 个字节中再次搜索（1000 `blocksize` + 1000 `span_index`）。如果查找继续失败，搜索窗口将以 1000 字节为单位继续扩展，直到最终找到分隔符或达到文件末尾。这个过程的一个视觉示例可以在图 9.5 中看到。

![c09_05.eps](img/c09_05.png)

图 9.5 递归分隔符搜索函数的视觉表示

要在文件中找到所有分隔符的实例，我们可以在一个循环中调用此函数，该循环将分块迭代，直到达到文件末尾。为此，我们将使用`while`循环。

列表 9.6 查找分隔符的所有实例

```
with open('foods.txt', 'rb') as file_handle:
 size = file_handle.seek(0,2) – 1    ①  
 more_data = True    ②  
    output = []
    current_position = next_position = 0
    while more_data:
 if current_position >= size:    ③  
            more_data = False
        else:
            current_position, next_position = get_next_part(file_handle, current_position, 0)
            output.append((current_position, next_position))
            current_position = current_position + next_position + 2 
```

实际上，这段代码完成了四件事情：

+   找到每个评论的起始位置和分隔符的字节数。

+   将所有这些位置保存到列表中。

+   将评论的字节位置分配给工作进程。

+   工作人员在他们接收的字节位置处理评论数据。

在初始化几个变量后，我们从字节 0 开始进入循环。每次找到分隔符时，当前位置将向前推进到分隔符之后的位置。例如，如果第一个分隔符从字节 627 开始，第一个评论由字节 0 到 626 组成。字节 0 和 626 将被追加到输出列表中，当前位置将推进到 628。我们将`next_position`变量增加 2，因为分隔符是两个字节（每个`‘\n’`是一个字节）。因此，由于我们并不真正关心将分隔符作为最终评论对象的一部分保留，我们将跳过它们。下一次分隔符的搜索将从字节 629 开始，这应该是下一个评论的第一个字符。这个过程一直持续到文件末尾。到那时，我们有一个元组的列表。每个元组的第一个元素代表起始字节，第二个元素代表在起始字节之后要读取的字节数。元组列表看起来像这样：

```
 [(0, 471),
 (473, 390),
 (865, 737),
 (1604, 414),
 (2020, 357),
 ...] 
```

在继续之前，使用`len`函数检查`output`列表的长度。列表应包含 568,454 个元素。

现在我们已经有一个包含所有审查字节位置的列表，我们需要创建一些指令将地址列表转换为实际审查的列表。为此，我们需要创建一个函数，该函数接受起始位置和字节数作为输入，读取指定字节位置的文件，并返回一个解析的审查对象。由于有数千条审查需要解析，我们可以使用 Dask 来加速此过程。图 9.6 展示了如何将工作分配给多个工作者。

![c09_06.eps](img/c09_06.png)

图 9.6 将解析代码映射到审查数据

实际上，地址列表将被分配给工作者；每个工作者将打开文件并在接收的字节位置解析审查。由于审查以 JSON 格式存储，我们将为每个审查创建一个字典对象来存储其属性。每个审查的属性看起来像这样：`'review/userId: A3SGXH7AUHU8GW\n'`，因此我们可以利用每个键以 ': ' 结尾的模式将数据分割成字典的键值对。下一个列表将展示一个执行此操作的函数。

列表 9.7 将每个字节流解析成键值对字典

```
def get_item(filename, start_index, delimiter_position, encoding='cp1252'):
 with open(filename, 'rb') as file_handle:    ①  
 file_handle.seek(start_index)    ②  
        text = file_handle.read(delimiter_position).decode(encoding)
 elements = text.strip().split('\n')    ③  
        key_value_pairs = [(element.split(': ')[0], element.split(': ')[1]) 
                               if len(element.split(': ')) > 1 
                               else ('unknown', element) 
 for element in elements]    ④  
        return dict(key_value_pairs) 
```

现在我们已经有一个可以解析文件指定部分的函数，我们需要将这些指令发送给工作者，以便他们可以将解析代码应用于数据。现在我们将所有内容整合在一起，创建一个包含解析审查的 Bag。

列表 9.8 生成审查的 Bag

```
reviews = bag.from_sequence(output).map(lambda x: get_item('foods.txt', x[0], x[1])) 
```

列表 9.8 中的代码做了两件事：首先，我们使用 Bag 数组的 `from_sequence` 函数将字节地址列表转换为 Bag。这创建了一个包含与原始列表相同字节地址列表的 Bag，但现在允许 Dask 将 Bag 的内容分发到工作者。接下来，调用 `map` 函数将每个字节地址元组转换为相应的审查对象。`Map` 实际上向工作者分配了字节地址的 Bag 和 `get_item` 函数中包含的指令（记住，当 Dask 以本地模式运行时，工作者是机器上的独立线程）。创建了一个新的名为 `reviews` 的 Bag，当它被计算时，将输出解析的审查。在 列表 9.8 中，我们通过一个 `lambda` 表达式传递 `get_item` 函数，这样我们就可以在动态输入 Bag 中每个项目的起始和结束字节地址的同时保持文件名参数固定。与之前一样，整个过程是惰性的。列表 9.8 的结果将显示创建了一个包含 101 个分区的 Bag。然而，从 Bag 中提取元素现在将产生非常不同的输出！

列表 9.9 从转换后的 Bag 中提取元素

```
reviews.take(2)

# Produces the following output:
'''({'product/productId': 'B001E4KFG0',
 'review/userId': 'A3SGXH7AUHU8GW',
  'review/profileName': 'delmartian',
  'review/helpfulness': '1/1',
  'review/score': '5.0',
  'review/time': '1303862400',
  'review/summary': 'Good Quality Dog Food',
  'review/text': 'I have bought several of the Vitality canned dog food products and have found them all to be of good quality. The product looks more like a stew than a processed meat and it smells better. My Labrador is finicky and she appreciates this product better than  most.'},
 {'product/productId': 'B00813GRG4',
  'review/userId': 'A1D87F6ZCVE5NK',
  'review/profileName': 'dll pa',
  'review/helpfulness': '0/0',
  'review/score': '1.0',
  'review/time': '1346976000',
  'review/summary': 'Not as Advertised',
  'review/text': 'Product arrived labeled as Jumbo Salted Peanuts...the peanuts were actually small sized unsalted. Not sure if this was an error or if the vendor intended to represent the product as "Jumbo".'})''' 
```

现在转换后的 Bag 中的每个元素都是一个包含所有评论属性的字典！这将使我们的分析变得容易得多。此外，如果我们计算转换后的 Bag 中的项目数量，我们也会得到一个截然不同的结果。

列表 9.10 计算转换后的 Bag 中的项目数量

```
from dask.diagnostics import ProgressBar

with ProgressBar():
    count = reviews.count().compute()
count

# Produces the following output:
'''
[########################################] | 100% Completed |  8.5s
568454
''' 
```

由于我们将原始文本组装成逻辑评论，Bag 中的元素数量已经大大减少。这个计数也符合斯坦福在数据集网页上声明的评论数量，因此我们可以确信我们已经正确解析了数据，没有遇到任何更多的编码问题！现在我们的数据更容易处理了，我们将探讨一些其他使用 Bags 操作数据的方法。

## 9.2 转换、过滤和折叠元素

与 Python 中的列表和其他通用集合不同，Bags 不可索引，这意味着无法以直接的方式访问 Bag 中的特定元素。这可能会使数据处理稍微有些挑战，直到你习惯于从转换的角度思考数据处理。如果你熟悉函数式编程或 MapReduce 风格的编程，这种思维方式会自然而然地出现。然而，如果你有 SQL、电子表格和 Pandas 的背景，一开始可能会觉得有点反直觉。如果情况是这样，请不要担心。经过一些练习，你也能开始从转换的角度思考数据处理！

我们接下来要使用的动机场景如下：

> 使用亚马逊精选食品评论数据集，通过使用评论分数作为阈值来标记评论为正面或负面。

### 9.2.1 使用 map 方法转换元素

让我们从简单开始——首先，我们将简单地获取整个数据集的所有评论分数。为此，我们将再次使用 `map` 函数。与其将我们试图做的事情视为获取评论分数，不如将其视为将我们的评论 Bag 转换为评论分数 Bag 的转换。我们需要某种函数，该函数将接受一个评论（字典）对象作为输入，并输出评论分数。一个执行此操作的函数看起来像这样。

列表 9.11 从字典中提取值

```
def get_score(element):
    score_numeric = float(element['review/score'])
    return score_numeric 
```

这只是普通的 Python。我们可以将任何字典传递给这个函数，如果它包含 `review/score` 键，这个函数会将值转换为浮点数并返回该值。如果我们使用这个函数映射我们的字典 Bag，它将把每个字典转换成一个包含相关评论分数的浮点数。这很简单。

列表 9.12 获取评论分数

```
review_scores = reviews.map(get_score)
review_scores.take(10)

# Produces the following output:
# (5.0, 1.0, 4.0, 2.0, 5.0, 4.0, 5.0, 5.0, 5.0, 5.0) 
```

`review_scores` Bag 现在包含所有原始评论分数。你创建的转换可以是任何有效的 Python 函数。例如，如果我们想根据评论分数将评论标记为正面或负面，我们可以使用这样的函数。

列表 9.13 将评论标记为正面或负面

```
def tag_positive_negative_by_score(element):
    if float(element['review/score']) > 3:
        element['review/sentiment'] = 'positive'
    else:
        element['review/sentiment'] = 'negative'
 return element

reviews.map(tag_positive_negative_by_score).take(2)

'''
Produces the following output:

({'product/productId': 'B001E4KFG0',
  'review/userId': 'A3SGXH7AUHU8GW',
  'review/profileName': 'delmartian',
  'review/helpfulness': '1/1',
  'review/score': '5.0',
  'review/time': '1303862400',
  'review/summary': 'Good Quality Dog Food',
  'review/text': 'I have bought several of the Vitality canned dog food products and have found them all to be of good quality. The product looks more like a stew than a processed meat and it smells better. My Labrador is finicky and she appreciates this product better than most.',
 'review/sentiment': 'positive'},  ①  
 {'product/productId': 'B00813GRG4',
  'review/userId': 'A1D87F6ZCVE5NK',
  'review/profileName': 'dll pa',
  'review/helpfulness': '0/0',
  'review/score': '1.0',
  'review/time': '1346976000',
  'review/summary': 'Not as Advertised',
  'review/text': 'Product arrived labeled as Jumbo Salted Peanuts...the peanuts were actually small sized unsalted. Not sure if this was an error or if the vendor intended to represent the product as "Jumbo".',
 'review/sentiment': 'negative'})'''    ②   
```

在 列表 9.13 中，我们如果评论的评分大于三星，则将其标记为正面；否则，将其标记为负面。您可以看到，当我们从转换后的包中取出一些元素时，新的 `review/sentiment` 元素会被显示出来。但是请注意：虽然看起来我们修改了原始数据，因为我们正在为每个字典分配新的键值对，但原始数据实际上保持不变。包，就像 DataFrames 和 Arrays 一样，是不可变对象。幕后发生的事情是每个旧字典被转换为其自身的副本，并添加了额外的键值对，从而保持原始数据不变。我们可以通过查看原始的 `reviews` 包来确认这一点。

列表 9.14 展示包的不可变性

```
reviews.take(1)

'''
Produces the following output:

({'product/productId': 'B001E4KFG0',
  'review/userId': 'A3SGXH7AUHU8GW',
  'review/profileName': 'delmartian',
 'review/helpfulness': '1/1',
  'review/score': '5.0',
  'review/time': '1303862400',
  'review/summary': 'Good Quality Dog Food',
  'review/text': 'I have bought several of the Vitality canned dog food products and have found them all to be of good quality. The product looks more like a stew than a processed meat and it smells better. My Labrador is finicky and she appreciates this product better than  most.'},)
''' 
```

如您所见，`review/sentiment` 键无处可寻。就像在处理 DataFrames 时一样，请注意不可变性，以确保您不会遇到数据消失的问题。

### 9.2.2 使用 filter 方法过滤包

包的第二项重要数据操作是过滤。尽管包没有提供轻松访问特定元素的方法，比如包中的第 45 个元素，但它们确实提供了一个轻松搜索特定数据的方法。过滤表达式是返回 `True` 或 `False` 的 Python 函数。`filter` 方法将过滤表达式映射到包上，任何在评估过滤表达式时返回 `True` 的元素都会被保留。相反，任何在评估过滤表达式时返回 `False` 的元素都会被丢弃。例如，如果我们想找到所有关于产品 `B001E4KFG0` 的评论，我们可以创建一个过滤表达式来返回这些数据。

列表 9.15 搜索特定产品

```
specific_item = reviews.filter(lambda element: element['product/productId'] == 'B001E4KFG0')
specific_item.take(5)

'''
Produces the following output:

/anaconda3/lib/python3.6/site-packages/dask/bag/core.py:2081: UserWarning: Insufficient elements for `take`. 5 elements requested, only 1 elements available. Try passing larger `npartitions` to `take`.
  "larger `npartitions` to `take`.".format(n, len(r)))

 ({'product/productId': 'B001E4KFG0',
  'review/userId': 'A3SGXH7AUHU8GW',
  'review/profileName': 'delmartian',
  'review/helpfulness': '1/1',
  'review/score': '5.0',
  'review/time': '1303862400',
  'review/summary': 'Good Quality Dog Food',
  'review/text': 'I have bought several of the Vitality canned dog food products and have found them all to be of good quality. The product looks more like a stew than a processed meat and it smells better. My Labrador is finicky and she appreciates this product better than  most.'},)
''' 
```

列表 9.15 返回我们请求的数据，同时还有一个警告告诉我们包中的元素比我们请求的少，表明我们指定的产品只有一个评论。我们还可以轻松地进行模糊匹配搜索。例如，我们可以找到所有提到“狗”的评论。

列表 9.16 查找所有提到“狗”的评论

```
keyword = reviews.filter(lambda element: 'dog' in element['review/text'])
keyword.take(5)

'''
Produces the following output:
({'product/productId': 'B001E4KFG0',
  'review/userId': 'A3SGXH7AUHU8GW',
  'review/profileName': 'delmartian',
  'review/helpfulness': '1/1',
  'review/score': '5.0',
  'review/time': '1303862400',
  'review/summary': 'Good Quality Dog Food',
  'review/text': 'I have bought several of the Vitality canned dog food products and have found them all to be of good quality. The product looks more like a stew than a processed meat and it smells better. My Labrador is finicky and she appreciates this product better than  most.'},
...)
''' 
```

而且，就像映射操作一样，过滤表达式也可以变得更加复杂。为了演示，让我们使用以下场景作为动机：

> 使用 Amazon Fine Foods Reviews 数据集，编写一个 filter 函数，移除其他亚马逊客户认为“有用”的评论。

亚马逊允许用户对评论的有用性进行评分。`review/helpfulness` 属性表示用户说评论有帮助的次数与用户为评论投票的次数之比。有用性为 1/3 表示有三个用户评估了评论，但只有一个人认为评论有帮助（这意味着其他两个人没有认为评论有帮助）。无用的评论可能要么是评论者不公平地给出了非常低的分数或非常高的分数而没有在评论中加以说明。可能最好从数据集中消除无用的评论，因为它们可能无法公平地代表产品的质量或价值。让我们通过比较有无无用评论的平均评论评分来查看无用的评论是如何影响数据的。首先，我们将创建一个过滤表达式，如果超过 75% 的投票用户认为评论有帮助，则该表达式将返回 `True`，从而删除低于该阈值的任何评论。

列表 9.17 一个过滤表达式，用于过滤掉无用的评论

```
def is_helpful(element):
 helpfulness = element['review/helpfulness'].strip().split('/')    ①  
    number_of_helpful_votes = float(helpfulness[0])
    number_of_total_votes = float(helpfulness[1])
    # Watch for divide by 0 errors
 if number_of_total_votes > 1:    ②  
        return number_of_helpful_votes / number_of_total_votes > 0.75
    else:
        return False 
```

与在列表 9.15 和 9.16 中使用 `lambda` 表达式定义的简单过滤表达式不同，我们将为此过滤表达式定义一个函数。在我们能够评估发现评论有帮助的用户百分比之前，我们首先必须通过解析和转换原始的有用性评分来计算这个百分比。同样，我们可以使用普通的 Python 和局部作用域变量来完成这项工作。我们在计算周围添加了一些保护措施，以捕获任何潜在的除以零错误（注意：实际上，这意味着我们假设尚未投票的评论被认为是无用的）。如果至少有一个投票，我们返回一个布尔表达式，如果超过 75% 的用户认为评论有帮助，则该表达式将评估为 True。现在我们可以将其应用于数据以查看会发生什么。

列表 9.18 查看过滤后的数据

```
helpful_reviews = reviews.filter(is_helpful)
helpful_reviews.take(2)

'''
Produces the following output:

({'product/productId': 'B000UA0QIQ',
  'review/userId': 'A395BORC6FGVXV',
  'review/profileName': 'Karl',
 'review/helpfulness': '3/3',    ①  
  'review/score': '2.0',
  'review/time': '1307923200',
  'review/summary': 'Cough Medicine',
  'review/text': 'If you are looking for the secret ingredient in Robitussin I believe I have found it.  I got this in addition to the Root Beer Extract I ordered (which was good) and made some cherry soda.  The flavor is very medicinal.'},
 {'product/productId': 'B0009XLVG0',
  'review/userId': 'A2725IB4YY9JEB',
  'review/profileName': 'A Poeng "SparkyGoHome"',
  'review/helpfulness': '4/4',
  'review/score': '5.0',
  'review/time': '1282867200',
 'review/summary': 'My cats LOVE this "diet" food better than their regular food',
  'review/text': "One of my boys needed to lose some weight and the other didn't.  I put this food on the floor for the chubby guy, and the protein-rich, no by-product food up higher where only my skinny boy can jump.  The higher food sits going stale.  They both really go for this food.  And my chubby boy has been losing about an ounce a week."})
''' 
```

### 9.2.3 在“包”上计算描述性统计

如预期的那样，过滤后的“包”中的所有评论都是“有帮助的”。现在让我们看看这如何影响评论评分。

列表 9.19 比较平均评论评分

```
helpful_review_scores = helpful_reviews.map(get_score)

with ProgressBar():
    all_mean = review_scores.mean().compute()
    helpful_mean = helpful_review_scores.mean().compute()
print(f"Mean Score of All Reviews: {round(all_mean, 2)}\nMean Score of Helpful Reviews: {round(helpful_mean,2)}")

# Produces the following output:
# Mean Score of All Reviews: 4.18
# Mean Score of Helpful Reviews: 4.37 
```

在 列表 9.19 中，我们首先通过映射 `get_score` 函数从过滤后的评论袋子中提取分数。然后，我们可以对包含评论分数的每个袋子调用 `mean` 方法。计算平均值后，输出将显示。比较平均值可以让我们看到评论的有用性与评论的情感之间是否存在任何关系。负面评论通常被视为有帮助的吗？无帮助的吗？比较平均值可以帮助我们回答这个问题。如所见，如果我们过滤掉无帮助评论，平均评论分数实际上略高于所有评论的平均分数。这很可能是由于负面评论在评论者没有很好地为负面分数辩护的情况下，往往会得到负面投票。我们可以通过查看有帮助或无帮助评论的平均长度来证实我们的怀疑。

列表 9.20 比较基于有用性的平均评论长度

```
def get_length(element):
    return len(element['review/text'])

with ProgressBar():
    review_length_helpful = helpful_reviews.map(get_length).mean().compute()
    review_length_unhelpful = reviews.filter(lambda review: not is_helpful(review)).map(get_length).mean().compute()
print(f"Mean Length of Helpful Reviews: {round(review_length_helpful, 2)}\nMean Length of Unhelpful Reviews: {round(review_length_unhelpful,2)}")

# Produces the following output:
# Mean Length of Helpful Reviews: 459.36
# Mean Length of Unhelpful Reviews: 379.32 
```

在 列表 9.20 中，我们将 map 和 filter 操作链式连接在一起以生成我们的结果。由于我们已经过滤掉了有帮助的评论，我们可以简单地映射 `get_length` 函数到有帮助评论的袋子上以提取每条评论的长度。然而，我们之前并没有隔离无帮助评论，所以我们做了以下操作：

1.  通过使用 `remove_unhelpful_reviews` 过滤表达式对评论袋进行过滤

1.  使用 `not` 操作符反转过滤表达式的行为（保留无帮助评论，丢弃有帮助评论）

1.  使用 `map` 与 `get_length` 函数一起计算每条无帮助评论的长度

1.  最后，计算了所有评论长度的平均值

看起来无帮助评论的平均长度确实比有帮助评论短。这意味着评论越长，越有可能被社区投票为有帮助。

### 9.2.4 使用 foldby 方法创建聚合函数

使用 Bags 的最后一个重要数据操作是 *折叠*。折叠是一种特殊的 reduce 操作。虽然 reduce 操作在本章中没有明确提及，但我们已经在整本书中看到了许多 reduce 操作，甚至在之前的代码列表中也是如此。正如你可能从名字猜到的，reduce 操作会将 Bag 中的项目集合减少到单个值。例如，之前代码列表中的`mean`方法将原始评论分数的 Bag 减少到单个值：平均值。reduce 操作通常涉及对 Bag 中的值进行某种聚合，例如求和、计数等。无论 reduce 操作做什么，它总是导致一个单一值。另一方面，折叠允许我们在聚合中添加一个分组。一个很好的例子是按评论分数计数评论的数量。与其使用 reduce 操作计数 Bag 中的所有项目，不如使用折叠操作可以让我们计数每个组中的项目数量。这意味着折叠操作将 Bag 中的元素数量减少到指定分组中存在的不同组数。在按评论分数计数评论的例子中，这将导致将我们的原始 Bag 减少到五个元素，因为有五种可能的不同的评论分数。图 9.7 展示了折叠的一个示例。

首先，我们需要定义两个函数来传递给`foldby`方法。这些函数被称为`binop`和`combine`函数。

![c09_07.png](img/c09_07.png)

图 9.7 折叠操作的示例

`binop`函数定义了每个组中的元素应该做什么，并且总是有两个参数：一个用于累加器，一个用于元素。累加器用于在`binop`函数的调用之间保持中间结果。在这个例子中，由于我们的`binop`函数是一个计数函数，它每次调用`binop`函数时都会将累加器加一。由于`binop`函数为组中的每个元素调用，这会导致每个组中的项目计数。如果需要访问每个元素的值，例如如果我们想求和评论分数，它可以通过`binop`函数的`element`参数访问。一个`sum`函数将简单地把元素加到累加器上。

`combine` 函数定义了在 Bag 的分区上`binop`函数的结果应该如何处理。例如，我们可能在几个分区中有评分是三颗星的评论。我们希望计算整个 Bag 中三颗星评论的总数，因此每个分区的中间结果应该相加。就像`binop`函数一样，`combine`函数的第一个参数是一个累加器，第二个参数是一个元素。构建这两个函数可能具有挑战性，但你可以有效地将其视为一个“按组”操作。`binop`函数指定了对分组数据的操作，而`combine`函数定义了跨分区的组应该如何处理。

现在我们来看看代码中的样子。

列表 9.21 使用`foldby`按评论评分计数

```
def count(accumulator, element):    ①  
    return accumulator + 1

def combine(total1, total2):    ②  
    return total1 + total2

with ProgressBar():    ③  
    count_of_reviews_by_score = reviews.foldby(get_score, count, 0, combine, 0).compute()
count_of_reviews_by_score 
```

`foldby`方法的五个必需参数，从左到右依次是`key`函数、`binop`函数、`binop`累加器的初始值、`combine`函数以及`combine`累加器的初始值。`key`函数定义了应该按什么值进行分组。通常，`key`函数将只返回一个用作分组键的值。在前面的例子中，它简单地使用本章前面定义的`get_score`函数返回评论评分的值。列表 9.21 的输出如下。

列表 9.22 `foldby`操作的输出

```
# [(5.0, 363122), (1.0, 52268), (4.0, 80655), (2.0, 29769), (3.0, 42640)] 
```

代码运行后留下的是一个元组列表，其中第一个元素是`key`，第二个元素是`binop`函数的结果。例如，有 363,122 条评论被评为五星级。鉴于平均评论评分较高，大多数评论给出了五星级评分并不令人惊讶。有趣的是，一星级评论的数量比两星级或三星级评论多。在这个数据集中，近 75%的所有评论都是五星级或一星级——似乎大多数评论者要么非常喜欢他们的购买，要么非常讨厌它。为了更好地了解数据，让我们深入了解一下评论评分和评论有用性的统计数据。

## 9.3 从 Bags 构建数组和 DataFrame

由于表格格式非常适合数值分析，因此即使你开始一个项目时使用的是非结构化数据集，随着你清理和整理数据，你可能需要将一些转换后的数据放入更结构化的格式中。因此，了解如何使用开始于 Bag 的数据构建其他类型的数据结构是很有用的。在本章中我们一直在查看的 Amazon Fine Foods 数据集中，我们有一些数值数据，例如之前计算出的评论分数和有用性百分比。为了更好地理解这些值告诉我们关于评论的信息，生成这些值的描述性统计信息将是有帮助的。正如我们在第六章中提到的，Dask 在 Dask Array API 的 `stats` 模块中提供了广泛的统计函数。现在，我们将看看如何将我们想要分析的 Bag 数据转换为 Dask Array，以便我们可以使用这些统计函数。首先，我们将创建一个函数，该函数将隔离评论分数并计算每个评论的有用性百分比。

列表 9.23 获取每个评论的评论分数和有用性评分的函数

```
def get_score_and_helpfulness(element):
 score_numeric = float(element['review/score'])    ①  
 helpfulness = element['review/helpfulness'].strip().split('/')    ②  
    number_of_helpful_votes = float(helpfulness[0])
    number_of_total_votes = float(helpfulness[1])
    # Watch for divide by 0 errors
    if number_of_total_votes > 0:
        helpfulness_percent = number_of_helpful_votes / number_of_total_votes
    else:
        helpfulness_percent = 0.
 return (score_numeric, helpfulness_percent)    ③   
```

列表 9.23 中的代码应该看起来很熟悉。它本质上结合了 `get_score` 函数和用于移除无用评论的过滤函数中的有用性分数计算。由于此函数返回两个值的元组，使用此函数映射评论的 Bag 将导致一个包含元组的 Bag。这有效地模仿了表格数据的行-列格式，因为 Bag 中的每个元组长度相同，并且每个元组的值具有相同的意义。

为了轻松地将具有适当结构的 Bag 转换为 DataFrame，Dask Bags 有一个 `to_dataframe` 方法。现在我们将创建一个包含评论分数和有用性值的 DataFrame。

列表 9.24 从 Bag 创建 DataFrame

```
scores_and_helpfulness = reviews.map(get_score_and_helpfulness).to_dataframe(meta={'Review Scores': float, 'Helpfulness Percent': float}) 
```

`to_dataframe` 方法接受一个参数，指定每列的名称和数据类型。这本质上与我们在第五章中介绍的 drop-assign-rename 模式多次看到的 `meta` 参数相同。该参数接受一个字典，其中键是列名，值是列的数据类型。在 DataFrame 中，你现在可以使用之前学到的所有关于 DataFrame 的知识来分析和可视化数据！例如，计算描述性统计与之前相同。

列表 9.25 计算描述性统计

```
with ProgressBar():
   scores_and_helpfulness_stats = scores_and_helpfulness.describe().compute()
scores_and_helpfulness_stats 
```

列表 9.25 生成如图 9.8 所示的输出。

![c09_08.png](img/c09_08.png)

图 9.8 评论分数和有用性百分比的描述性统计

回顾评分的描述性统计为我们提供了一些额外的洞察，但总体上只是告诉我们我们已经知道的事情：评论几乎都是正面的。然而，有用率的百分比却有点更有趣。平均有用率评分仅为约 41%，这表明在大多数情况下，评论者并没有发现评论是有帮助的。然而，这很可能是由于大量没有投票的评论数量较多所影响。这可能表明，亚马逊购物者通常对食品产品的评论持冷漠态度，因此当评论有帮助时不会特意去说些什么——这可能是因为口味差异很大——或者典型的亚马逊购物者确实没有发现这些评论很有帮助。也许将这些建议与对其他类型（非食品）商品的评论进行比较，看看这会不会在评论的参与度上有所差异，会很有趣。

## 9.4 使用 Bags 进行 NLTK 的并行文本分析

正如我们研究了如何在 Bags 中转换和过滤元素，可能已经对你有所启示：如果所有的转换函数都是普通的 Python，我们应该能够使用任何与通用集合一起工作的 Python 库——这正是 Bags 如此强大和灵活的原因！在本节中，我们将通过一些典型任务来介绍如何使用流行的文本分析库 NLTK（自然语言工具包）准备和分析文本数据。为了激发这个示例，我们将使用以下场景：

> 使用 NLTK 和 Dask Bags，找出亚马逊产品正负评论文本中最常提到的短语，以了解评论者在评论中经常讨论的内容。

### 9.4.1 双语分析的基本原理

为了了解这个数据集中的评论者都在写些什么，我们将对评论文本进行*二元分析*。二元是文本中相邻单词的成对。二元通常比简单地计数单个单词的频率更有用，因为它们通常提供了更多的上下文。例如，我们可能会预期正面评论中“好”这个词会非常频繁地出现，但这并不能真正帮助我们理解*什么是好*。二元“好味道”或“好包装”告诉我们评论者对产品持正面看法的很多信息。为了更好地理解评论的真实主题或情感，我们还需要做的一件事是移除那些不帮助传达该信息的单词。英语中许多单词为句子增添了结构，但并不传达信息。例如，像“the”、“a”和“an”这样的冠词并不提供任何上下文或信息。因为这些单词非常常见（并且对于正确的句子结构是必要的），我们在正面评论和负面评论中都同样可能找到这些单词。由于它们不提供任何信息，我们将移除它们。这些被称为*停用词*，在进行文本分析时，检测和移除停用词是最重要的数据准备任务之一。图 9.9 展示了几个常见停用词的示例。

![c09_09.eps](img/c09_09.png)

图 9.9 停用词示例

我们将遵循以下步骤进行二元分析：

1.  提取文本数据。

1.  移除停用词。

1.  创建二元。

1.  计算二元频率。

1.  找到前 10 个二元。

### 9.4.2 提取标记和过滤停用词

在我们开始之前，请确保您已经正确地在 Python 环境中设置了 NLTK。有关安装和配置 NLTK 的说明，请参阅附录。安装了 NLTK 之后，我们需要将相关模块导入到当前工作区；然后我们将创建一些函数来帮助我们进行数据准备。

列表 9.26 提取和过滤函数

```
from nltk.corpus import stopwords 
from nltk.tokenize import RegexpTokenizer
from functools import partial

tokenizer = RegexpTokenizer(r'\w+')    ①  

def extract_reviews(element):    ②  
    return element['review/text'].lower()

def filter_stopword(word, stopwords):    ③  
    return word not in stopwords

def filter_stopwords(tokens, stopwords):    ④  
    return list(filter(partial(filter_stopword, stopwords=stopwords), tokens))

stopword_set = set(stopwords.words('english'))    ⑤   
```

在列表 9.26 中，我们定义了一些函数来帮助从原始的 Bag 中抓取评论文本并过滤掉停用词。需要指出的一点是`filter_stopwords`函数内部使用了`partial`函数。使用`partial`函数允许我们在保持`word`参数动态的同时冻结`stopwords`参数的值。由于我们想要将每个单词与相同的停用词列表进行比较，因此`stopwords`参数的值应该保持静态。在定义了我们的数据准备函数之后，我们现在将映射到评论 Bag 上以提取和清理评论文本。

列表 9.27 提取、标记化和清理评论文本

```
review_text = reviews.map(extract_reviews)    ①  
review_text_tokens = review_text.map(tokenizer.tokenize)    ②  
review_text_clean = review_text_tokens.map(partial(filter_stopwords, stopwords=stopword_set))    ③  

review_text_clean.take(1)

# Produces the following output:
'''
(['bought',
  'several',
  'vitality',
  'canned',
  'dog',
  'food',
  'products',
  'found',
  'good',
  'quality',
  'product',
  'looks',
  'like',
  'stew',
  'processed',
  'meat',
  'smells',
  'better',
  'labrador',
  'finicky',
  'appreciates',
  'product',
  'better'],)
''' 
```

列表 9.27 中的代码应该相当直接。我们只是简单地使用 `map` 函数将提取、分词和过滤函数应用于评论的词袋。正如你所见，我们得到了一个包含列表的词袋，每个列表包含每个评论文本中找到的所有独特非停用词。如果我们从这个新词袋中取一个元素，我们会得到第一个评论中所有单词的列表（除了停用词）。这一点很重要：目前我们的词袋是一个嵌套集合。我们稍后会回到这一点。然而，现在我们有了每个评论的清洁单词列表，我们将把我们的标记列表词袋转换成大词袋列表。

列表 9.28 创建大词袋

```
def make_bigrams(tokens):
    return set(nltk.bigrams(tokens))

review_bigrams = review_text_clean.map(make_bigrams)
review_bigrams.take(2)

# Produces the following (abbreviated) output:
'''
({('appreciates', 'product'),
  ('better', 'labrador'),
  ('bought', 'several'),
  ('canned', 'dog'),
   ...
  ('vitality', 'canned')},
 {('actually', 'small'),
  ('arrived', 'labeled'),
  ...
  ('unsalted', 'sure'),
  ('vendor', 'intended')})

''' 
```

在 列表 9.28 中，我们只是有一个映射到之前创建的词袋的另一个函数。这同样非常令人兴奋，因为这个过程完全使用 Dask 并行化。这意味着我们可以使用完全相同的代码来分析数十亿或数万亿条评论！正如你所见，我们现在有一个大词袋的列表。然而，我们仍然有嵌套的数据结构。取两个元素会产生两个大词袋的列表。我们想要找到整个词袋中最频繁的大词袋，因此我们需要消除嵌套结构。这被称为 *平滑* 词袋。平滑移除一个嵌套层级；例如，包含 5 个元素的列表的列表变成一个包含所有 10 个元素的单一列表。

列表 9.29 平滑大词袋

```
all_bigrams = review_bigrams.flatten()
all_bigrams.take(10)

# Produces the following output:
'''
(('product', 'better'),
 ('finicky', 'appreciates'),
 ('meat', 'smells'),
 ('looks', 'like'),
 ('good', 'quality'),
 ('vitality', 'canned'),
 ('like', 'stew'),
 ('processed', 'meat'),
 ('labrador', 'finicky'),
 ('several', 'vitality'))
''' 
```

在 列表 9.29 中平滑词袋之后，我们现在剩下的是一个包含所有大词袋且没有嵌套的词袋。现在不再可能确定哪个大词袋来自哪个评论，但这没关系，因为这对我们的分析并不重要。我们想要做的是使用大词袋作为键来折叠这个词袋，并计算每个大词袋在数据集中出现的次数。我们可以重用本章中定义的 `count` 和 `compute` 函数。

列表 9.30 计数大词袋并找出最常见的 10 个大词袋

```
with ProgressBar():
    top10_bigrams = all_bigrams.foldby(lambda x: x, count, 0, combine, 0).topk(10, key=lambda x: x[1]).compute()
top10_bigrams

# Produces the following output:
'''
[########################################] | 100% Completed | 11min  7.6s
 [(('br', 'br'), 103258),
 (('amazon', 'com'), 15142),
 (('highly', 'recommend'), 14017),
 (('taste', 'like'), 13251),
 (('gluten', 'free'), 11641),
 (('grocery', 'store'), 11627),
 (('k', 'cups'), 11102),
 (('much', 'better'), 10681),
 (('http', 'www'), 10575),
 (('www', 'amazon'), 10517)]
''' 
```

列表 9.30 中的 `foldby` 函数看起来与本章前面看到的 `foldby` 函数完全一样。然而，我们给它链接着一个新的方法，`topk`，当 Bag 按降序排序时，它会获取前 *k* 个元素。在先前的例子中，我们通过方法的第一个参数得到了前 10 个元素。第二个参数，`key` 参数，定义了 Bag 应该按什么排序。折叠函数返回一个包含元组的 Bag，其中第一个元素是键，第二个元素是频率。我们想要找到最频繁的 10 个二元组，所以 Bag 应该按每个元组的第二个元素排序。因此，`key` 函数简单地返回每个元组的频率元素。由于`key` 函数非常简单，所以已经通过使用 `lambda` 表达式进行了简化。看一下最常见的二元组，看起来我们有一些无用的条目。例如，“amazon com”是第二频繁的二元组。这是有道理的，因为评论来自亚马逊。看起来一些 HTML 也可能泄漏到了评论中，因为“br br”是最常见的二元组。这是指 HTML 标签`<br>`，表示空白。这些词完全没有帮助或描述性，所以我们应该将它们添加到我们的停用词列表中，并重新运行二元组分析。

列表 9.31 添加更多停用词并重新运行分析

```
more_stopwords = {'br', 'amazon', 'com', 'http', 'www', 'href', 'gp'} 
all_stopwords = stopword_set.union(more_stopwords)    ①  

filtered_bigrams = review_text_tokens.map(partial(filter_stopwords, stopwords=all_stopwords)).map(make_bigrams).flatten()

with ProgressBar():
    top10_bigrams = filtered_bigrams.foldby(lambda x: x, count, 0, combine, 0).topk(10, key=lambda x: x[1]).compute()
top10_bigrams

# Produces the following output:
'''
[########################################] | 100% Completed | 11min 19.9s
 [(('highly', 'recommend'), 14024),
 (('taste', 'like'), 13343),
 (('gluten', 'free'), 11641),
 (('grocery', 'store'), 11630),
 (('k', 'cups'), 11102),
 (('much', 'better'), 10695),
 (('tastes', 'like'), 10471),
 (('great', 'product'), 9192),
 (('cup', 'coffee'), 8988),
 (('really', 'good'), 8897)]
''' 
```

### 9.4.3 分析二元组

现在我们已经移除了额外的停用词，我们可以看到一些清晰的主题。例如，“k 杯”和“咖啡”被提及很多次。这可能是由于许多评论是针对 Keurig 咖啡机的咖啡胶囊。最常见的二元组是“强烈推荐”，这也很有道理，因为许多评论都是积极的。我们可以继续迭代我们的停用词列表，看看是否有新的模式出现（也许我们可以移除像“喜欢”和“商店”这样的词，因为它们没有提供太多信息），但也很想看看负面评论的二元组列表看起来如何。为了结束本章，我们将过滤原始评论集，只保留得到一星或两星的评论，然后看看哪些二元组是最常见的。

列表 9.32 寻找负面评论中最常见的二元组

```
negative_review_text = reviews.filter(lambda review: float(review['review/score']) < 3).map(extract_reviews)    ①  

negative_review_text_tokens = negative_review_text.map(tokenizer.tokenize)    ②  

negative_review_text_clean = negative_review_text_tokens.map(partial(filter_stopwords,
stopwords=all_stopwords))

negative_review_bigrams = negative_review_text_clean.map(make_bigrams)
negative_bigrams = negative_review_bigrams.flatten()

with ProgressBar():
    top10_negative_bigrams = negative_bigrams.foldby(lambda x: x, count, 0, combine, 0).topk(10, key=lambda x: x[1]).compute()
top10_negative_bigrams

# Produces the following output:
'''
[########################################] | 100% Completed |  2min 25.9s
 [(('taste', 'like'), 3352),
 (('tastes', 'like'), 2858),
 (('waste', 'money'), 2262),
 (('k', 'cups'), 1892),
 (('much', 'better'), 1659),
 (('thought', 'would'), 1604),
 (('tasted', 'like'), 1515),
 (('grocery', 'store'), 1489),
 (('would', 'recommend'), 1445),
 (('taste', 'good'), 1408)]
''' 
```

从 列表 9.32 获得的大词组与所有评论中的大词组有一些相似之处，但也包含一些独特的大词组，这些大词组显示了用户对产品的挫败感或失望（例如，“thought would”、“waste money”等等）。有趣的是，“taste good”是负面评论的大词组。这可能是因为评论者会说类似于“我想它会尝起来很好”或“它不好吃。”这表明数据集需要做更多的工作——可能需要更多的停用词——但现在你有了所有需要的工具来做这件事！我们将在下一章回到这个数据集，届时我们将使用 Dask 的机器学习管道构建一个情感分类器，该分类器将尝试根据文本预测评论是正面还是负面。同时，希望你已经开始欣赏 Dask Bags 在非结构化数据分析中的强大和灵活性。

## 摘要

+   非结构化数据，如文本，不适合使用 DataFrame 进行分析。Dask Bags 是一个更灵活的解决方案，并且对于操作非结构化数据很有用。

+   Bags 是无序的，并且没有索引的概念（与 DataFrame 不同）。要访问 Bag 的元素，可以使用 `take` 方法。

+   `map` 方法用于使用用户定义的函数将 Bag 的每个元素进行转换。

+   `foldby` 函数使得在映射函数之前对 Bag 的元素进行聚合成为可能。这可以用于所有类型的聚合函数。

+   在分析文本数据时，对文本进行分词和去除停用词有助于提取文本的潜在含义。

+   大词组用于从文本中提取可能比其组成单词更有意义的短语（例如，“不好”与“不”和“好”单独使用时的区别）。

# 10

使用 Dask-ML 进行机器学习

**本章涵盖**

+   使用 Dask-ML API 构建机器学习模型

+   使用 Dask-ML API 扩展 scikit-learn

+   使用交叉验证网格搜索验证模型和调整超参数

+   使用序列化保存和发布训练好的模型

数据科学家普遍认为，80/20 规则确实适用于数据科学：也就是说，80% 的时间用于为机器学习项目准备数据，其余 20% 的时间是实际构建和测试机器学习模型。这本书也不例外！到目前为止，我们已经完成了两个不同数据集的收集、清洗和探索过程，使用了两种不同的“风味”——使用 DataFrame 和使用 Bag。现在是时候继续前进，构建我们自己的机器学习模型了！为了参考，图 10.1 展示了我们在工作流程中的进展。我们几乎到达了终点！

![c10_01.eps](img/c10_01.png)

图 10.1 在彻底完成数据准备之后，现在是时候转向模型构建了。

在本章中，我们将查看 Dask 的最后一个主要 API：Dask-ML。正如我们看到的，Dask DataFrames 并行化 Pandas，Dask Arrays 并行化 NumPy，Dask-ML 是 scikit-learn 的并行实现。图 10.2 展示了 Dask API 与其提供的底层功能之间的关系。

![c10_02.eps](img/c10_02.png)

图 10.2 Dask API 组件回顾

如果你之前有使用 scikit-learn 的经验，你会发现 API 非常熟悉；如果没有，这里学到的知识应该足以让你能够自己继续探索 scikit-learn！Dask-ML 是 Dask 中相对较新的功能，因此与 Dask 的其他 API 相比，它没有太多的时间来成熟。然而，它仍然提供了广泛的功能，并且设计时考虑了灵活性，使其能够解决大多数通常使用 scikit-learn 解决的问题。我们将从上一章的 Amazon Fine Foods 评论继续，并使用以下场景作为探索 Dask-ML 的背景：

> 使用 Amazon Fine Foods 评论数据集，使用 Dask-ML 训练一个情感分类器模型，该模型可以解释评论是正面还是负面，而无需知道评论分数。

## 10.1 使用 Dask-ML 构建线性模型

在我们开始构建模型之前，我们需要处理一些事情：

1.  我们需要使用第九章中的代码将评论标记为正面或负面。

1.  然后，我们需要将数据转换成机器学习模型可以理解的形式。

1.  最后，我们需要留出一小部分数据用于测试和验证我们模型的准确性。

首先，评论需要被标记为正面或负面。我们在第九章中通过评论者提供的评论分数进行了一些代码操作来实现这一点。如果评论得到三个星或以上，我们将评论标记为正面。如果评论得到两个星或以下，我们将评论标记为负面。为了回顾，以下是用来完成这一操作的代码。

列表 10.1 根据评论分数标记评论数据

```
import dask.bag as bag
import os
from dask.diagnostics import ProgressBar

os.chdir('/Users/jesse/Documents')    ①  
raw_data = bag.read_text('foods.txt')

def get_next_part(file, start_index, span_index=0, blocksize=1024):    ②  
    file.seek(start_index)
    buffer = file.read(blocksize + span_index).decode('cp1252')
    delimiter_position = buffer.find('\n\n')
    if delimiter_position == -1:
        return get_next_part(file, start_index, span_index + blocksize)
    else:
        file.seek(start_index)
        return start_index, delimiter_position

def get_item(filename, start_index, delimiter_position, encoding='cp1252'):    ③  
    with open(filename, 'rb') as file_handle:
        file_handle.seek(start_index)
        text = file_handle.read(delimiter_position).decode(encoding)
        elements = text.strip().split('\n')
        key_value_pairs = [(element.split(': ')[0], element.split(': ')[1]) 
                               if len(element.split(': ')) > 1 
                               else ('unknown', element) 
                               for element in elements]
        return dict(key_value_pairs)

with open('foods.txt', 'rb') as file_handle:    ④  
    size = file_handle.seek(0,2) - 1
    more_data = True
    output = []
    current_position = next_position = 0
    while more_data:
 if current_position >= size:
            more_data = False
        else:
            current_position, next_position = get_next_part(file_handle, current_position, 0)
            output.append((current_position, next_position))
            current_position = current_position + next_position + 2

reviews = bag.from_sequence(output).map(lambda x: get_item('foods.txt', x[0], x[1]))    ⑤  

def tag_positive_negative_by_score(element):    ⑥  
    if float(element['review/score']) > 3:
        element['review/sentiment'] = 'positive'
    else:
        element['review/sentiment'] = 'negative'
    return element

tagged_reviews = reviews.map(tag_positive_negative_by_score) 
```

### 10.1.1 使用二进制向量化准备数据

现在我们已经再次标记了评论，我们需要将评论文本转换为机器学习算法可以理解的形式。我们人类可以直观地理解，如果有人说一个产品是“很好”，那么这个人可能对这个产品有积极的情感。然而，计算机通常并不具备与人类相同的语言理解能力——计算机本身并不理解“很好”的含义或它如何转化为对产品的情感。然而，想想刚才说过的话：如果一个人说一个产品是“很好”，他们可能对这个产品有积极的情感。这是我们可以在数据中寻找的模式。使用“很好”这个词的评论是否比没有使用这个词的评论更有可能为正面？如果是这样，我们就可以说，评论中出现“很好”这个词会使它有更大的可能性是正面的。这正是将文本数据转换为机器可理解格式的一种常见方法，称为 *二元向量化*。使用二元向量化，我们取一个 *语料库*，即我们评论数据中出现的所有独特单词的唯一列表，并生成一个由 1 和 0 组成的向量，其中 1 表示单词的存在，而 0 表示单词的缺失。

![c10_03.eps](img/c10_03.png)

图 10.3 二元向量化的示例

在 图 10.3 中，您可以看到在原始文本中出现的单词，如“很多”和“有趣”，在二元向量中被分配为 1，而那些在原始文本中没有出现（但在其他文本样本中出现）的单词则标记为 0。一旦文本经过二元向量化转换，我们就可以使用任何标准分类算法，例如逻辑回归，来找出单词出现与情感之间的相关性。这反过来又可以帮助我们构建一个模型，将评论分类为正面或负面，即使我们没有实际的评论评分。让我们看看如何将我们的原始评论转换为二元向量数组。

首先，我们将应用在第九章中应用的一些转换来分词文本并去除停用词（如果您是第一次运行此代码，请确保您已遵循附录中的说明正确设置 NLTK）。

列表 10.2 分词文本和去除停用词

```
from nltk.corpus import stopwords
from nltk.tokenize import RegexpTokenizer
from functools import partial

tokenizer = RegexpTokenizer(r'\w+')

def extract_reviews(element):    ①  
    element['review/tokens'] = element['review/text'].lower()
    return element

def tokenize_reviews(element):    ②  
    element['review/tokens'] = tokenizer.tokenize(element['review/tokens'])
    return element

def filter_stopword(word, stopwords):    ③  
    return word not in stopwords

def filter_stopwords(element, stopwords):    ④  
    element['review/tokens'] = list(filter(partial(filter_stopword, stopwords=stopwords), element['review/tokens']))
    return element

stopword_set = set(stopwords.words('english'))
more_stopwords = {'br', 'amazon', 'com', 'http', 'www', 'href', 'gp'}    ⑤  
all_stopwords = stopword_set.union(more_stopwords)

review_extracted_text = tagged_reviews.map(extract_reviews)    ⑥  

review_tokens = review_extracted_text.map(tokenize_reviews)
review_text_clean = review_tokens.map(partial(filter_stopwords, stopwords=all_stopwords)) 
```

如您在第九章中已经看到的 列表 10.2 的代码，我们将继续前进。使用清洗和分词后的评论数据，让我们快速统计一下在评论中出现的独特单词的数量。为此，我们将重新访问 Bag API 中的几个内置函数。

列表 10.3 计算亚马逊美食评论集中的独特单词数量

```
def extract_tokens(element):    ①  
    return element['review/tokens']

extracted_tokens = review_text_clean.map(extract_tokens)
unique_tokens = extracted_tokens.flatten().distinct()    ②  

with ProgressBar():
 number_of_tokens = unique_tokens.count().compute()    ③  
number_of_tokens

#Produces the following output:
# 114290 
```

这段代码看起来应该很熟悉。唯一值得注意的是，提取的标记必须被展平以获得所有单词的唯一列表。因为`extract_tokens`函数返回一个字符串列表的列表，我们需要使用`flatten`在应用`distinct`之前连接所有内部列表。根据我们的代码，我们的 568,454 条评论中出现了 114,290 个独特的单词。这意味着我们用二进制向量化产生的数组将是 568,454 行乘以 114,290 列，或者 649 亿个一和零。以每个布尔值一个字节计算，通过 NumPy 的数据大小，这大约是 64GB 的数据。虽然 Dask 当然能够处理这样的大型数组，但为了使这个解决方案更容易快速运行，我们将稍微缩小一下练习的范围。我们不会使用 114,290 个独特单词的整个语料库，而是使用评论数据集中使用频率最高的前 100 个单词的语料库。如果您想使用更大的或更小的语料库，可以轻松修改代码以使用前 1,000 个或前 10 个单词。如果您愿意，也可以修改代码以使用整个语料库。无论您选择的语料库大小如何，所有代码都将正常工作。当然，在实践中，最好从整个语料库开始——通过只选择前 100 个单词，我们可能会错过一些不常见但却是目标变量强预测器的模式。再次强调，我只是在为了快速运行的示例而建议缩小规模。让我们看看如何获取语料库中最常见的 100 个单词。

列表 10.4 在评论数据集中查找最常见的 100 个单词

```
def count(accumulator, element):    ①  
    return accumulator + 1

def combine(total_1, total_2):    ②  
    return total_1 + total_2

with ProgressBar():    ③  
    token_counts = extracted_tokens.flatten().foldby(lambda x: x, count, 0, combine, 0).compute()

top_tokens = sorted(token_counts, key=lambda x: x[1], reverse=True)    ④  
top_100_tokens = list(map(lambda x: x[0], top_tokens[:100]))    ⑤   
```

再次，这段代码应该看起来很熟悉，因为我们已经在上一章中查看了一些折叠的例子。和之前一样，我们使用`count`和`combine`函数来计算语料库中每个单词的出现次数。折叠的结果给我们一个元组的列表，其中每个元组的第 0 个元素是单词，第 1 个元素是该单词出现次数的计数。使用 Python 内置的`sorted`方法，我们根据每个元组的第 1 个元素（频率计数）进行排序，以返回一个按降序排序的元组列表。最后，我们使用`map`函数从排序后的元组中提取单词，以返回使用频率最高的前 100 个单词的列表。现在我们有了最终的语料库，我们可以对评论标记应用二进制向量化。我们将通过搜索每个评论是否包含语料库中的单词来实现这一点。

列表 10.5 通过应用二进制向量化生成训练数据

```
import numpy as np
def vectorize_tokens(element):    ①  
    vectorized_tokens = np.where(np.isin(top_100_tokens, element['review/tokens']), 1, 0)
    element['review/token_vector'] = vectorized_tokens
    return element

def prep_model_data(element):    ②  
    return {'target': 1 if element['review/sentiment'] == 'positive' else 0,
            'features': element['review/token_vector']}

model_data = review_text_clean.map(vectorize_tokens).map(prep_model_data)    ③  

model_data.take(5)

'''
Produces the following output:
({'target': 1,
  'features': array([1, 1, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
         0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0,
         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
         0, 0, 0, 0, 0, 0, 0, 0])},
 ...
 {'target': 1,
  'features': array([0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
         0, 0, 0, 0, 0, 0, 0, 0])})

''' 
```

代码列表 10.5 中的代码展示了另一个很好的例子，说明了我们如何将其他库如 NumPy 混合到 Dask 中。在这里，我们使用 NumPy 的 `where` 函数来比较语料库中的单词列表与每个评论的标记列表。这为每个评论生成一个包含 100 个一和零的向量，正如你在示例输出中所看到的。我们还对情感标签应用了二进制向量化，这是我们想要预测的目标——也称为我们的 *目标*。代码的结果返回一个字典包，其中每个字典对象代表一个评论，并包含其各自的二进制值。我们正在接近构建我们的模型，但有一个重要的事情阻碍了我们：我们的数据仍然在包中，它需要以数组的形式存在于 Dask-ML 中。之前，我们通过首先将其转换为 DataFrame，然后使用 DataFrame 的 `values` 属性直接访问底层数组来将数据从包转换为数组。我们也可以这样做，但 DataFrame 在处理大量列时通常表现不佳。相反，我们将使用在二进制向量化步骤中产生的现有 NumPy 数组，并将它们连接成一个大的 Dask 数组。换句话说，我们将通过连接将一系列数组 *减少* 到单个数组。图 10.4 展示了我们想要实现的可视化表示。

![c10_04.eps](img/c10_04.png)

图 10.4 将原始数据向量化为数组包，然后连接到单个数组

实际上，我们是一行一行地从零开始构建 Dask 数组。这实际上相当快且高效，因为 Dask 的懒加载评估意味着我们主要处理元数据，直到我们真正尝试将数据在最终数组中具体化。让我们看看如何在代码中实现这一点。

代码列表 10.6 创建特征数组

```
from dask import array as dask_array
def stacker(partition):    ①  
    return dask_array.concatenate([element for element in partition])

with ProgressBar():    ②  
    feature_arrays = model_data.pluck('features').map(lambda x: dask_array.from_array(x, 1000).reshape(1,-1)).reduction(perpartition=stacker, aggregate=stacker)
    feature_array = feature_arrays.compute()
feature_array

#Produces the following output:
# dask.array<concatenate, shape=(568454, 100), dtype=int64, chunksize=(1, 100)> 
```

列表 10.6 包含了几个我们将要展开的新方法。首先是来自 Dask 数组 API 的 `concatenate` 函数。它将连接或组合一系列 Dask 数组成为一个单一的 Dask 数组。由于我们最终想要将 568,454 个向量组合成一个大的数组，这正是我们想要的函数。由于数据分布在大约 100 个分区中，我们需要将每个分区的数组列表缩减成一个单一的数组，然后将 100 个分区级别的数组组合成一个最终的大的数组。这可以通过 Dask 数组的 `reduction` 方法来完成。这个函数与 `map` 函数的工作方式略有不同，因为它传递给它的函数应该接收整个分区而不是单个元素。在将 `from_array` 函数映射到每个元素之后，每个分区本质上是一个懒加载的 Dask 数组对象列表。这正是 `dask_array.concatenate` 输入所想要的。然而，传递给我们的 `stacker` 函数的分区对象恰好是一个生成器对象，而 `dask_array.concatenate` 无法处理。因此，我们必须通过列表推导式将其实体化成一个列表。你可能会想，一开始，这可能是适得其反的，因为将分区实体化成列表会带来数据。然而，分区恰好是一个懒加载的 Dask 数组对象列表，所以实际上被传递的数据只有一些元数据和跟踪到目前为止所发生计算的有向无环图（DAG）。我们可以看到，我们得到了想要的结果，因为新的数组形状表明它有 568,454 行和 100 列。特征数组的形状可以在 图 10.5 中看到。

![c10_05.eps](img/c10_05.png)

图 10.5 特征数组的形状

由于我们已经对数据做了很多处理，现在保存我们的进度将是一个合适的时间点。在训练模型之前将数据写入也会加快速度，因为数据已经处于构建模型所需的形状。数组 API 包含一个方法，可以使用 ZARR 格式将 Dask 数组写入磁盘，ZARR 是类似于 Parquet 的列存储格式。文件格式的具体细节在这里并不重要——我们只是使用 ZARR，因为数组 API 使读写该格式变得容易。我们将快速将准备好的数据写入磁盘，并读取回来以实现快速访问。

列表 10.7 将数据写入 ZARR 并读取

```
with ProgressBar():
    feature_array.rechunk(5000).to_zarr('sentiment_feature_array.zarr')
    feature_array = dask_array.from_zarr('sentiment_feature_array.zarr')

with ProgressBar():
    target_arrays = model_data.pluck('target').map(lambda x: dask_array.from_array(x, 1000).reshape(-1,1)).reduction(perpartition=stacker, aggregate=stacker)
    target_arrays.compute().rechunk(5000).to_zarr('sentiment_target_array.zarr')
    target_array = dask_array.from_zarr('sentiment_target_array.zarr') 
```

列表 10.7 非常直接——因为我们已经通过在 列表 10.6 中所做的连接操作，将特征数组转换成了我们想要的形状，所以我们只需要保存它。我们重复使用连接代码在目标数组数据上，以对目标数据进行相同的处理过程。唯一值得指出的是我们决定重新分块数据。你可能已经注意到在连接之后，数组有一个块大小为 (1,100)。这意味着每个块包含一行和 100 列。ZARR 格式为每个块写入一个文件，这意味着如果我们不重新分块数据，我们将产生 568,454 个单独的文件。这会非常低效，因为从磁盘获取数据涉及到的开销很大——无论我们是在本地模式还是在大集群上运行 Dask，情况都是如此。通常，我们希望每个块的大小在 10 MB 到 1 GB 之间，以最小化 I/O 开销。在这个例子中，我选择了每个块 5,000 行的大小，因此我们最终得到大约 100 个文件，这与原始数据被分割成的 100 个分区相似。我们还遵循了将目标变量转换为数组并将其写入磁盘的相同过程。现在我们终于准备好构建我们的模型了！

### 10.1.2 使用 Dask-ML 构建逻辑回归模型

我们将首先使用 Dask-ML API 内置的算法：逻辑回归。逻辑回归是一种可以用来预测二元（是或否、好或坏等）结果的算法。这完美符合我们构建一个预测评论情感的模型的愿望，因为情感是离散的：它是积极的或消极的。但我们如何知道我们的模型在预测情感方面有多好？或者，换一种说法，我们如何确保我们的模型实际上在数据中学习了有用的模式？为了做到这一点，我们想要留出一部分评论，算法不允许其查看和学习。这被称为 *保留集* 或 *测试集*。如果模型在预测保留集的结果方面做得很好，我们可以合理地相信模型实际上已经学习了有用的模式，这些模式可以很好地推广到我们的问题上。否则，如果模型在保留集上表现不佳，这很可能是由于算法捕捉到了训练数据中独特的强烈模式。这被称为对训练集的 *过度拟合*，应该避免。Dask-ML，就像 scikit-learn 一样，有一些工具可以帮助我们随机选择一个保留集，我们可以用它来进行验证。让我们看看如何分割数据并构建一个逻辑回归模型。

列表 10.8 构建逻辑回归

```
from dask_ml.linear_model import LogisticRegression
from dask_ml.model_selection import train_test_split

X = feature_array
y = target_array.flatten()

X_train, X_test, y_train, y_test = train_test_split(X, y, random_state=42)    ①  

lr = LogisticRegression()

with ProgressBar():
 lr.fit(X_train, y_train)    ②   
```

在列表 10.8 中，现在我们已经完成了所有艰难的数据准备工作，构建模型本身相对简单。`train_test_split`函数会随机为我们分割出一个保留集；然后，只需将特征(`X`)和目标(`y`)输入到`LogisticRegression`对象的`fit`方法即可。值得一提的是，我们将`train_test_split`函数的`random_state`参数设置为 42，你可能想知道为什么。这个参数的值并不重要——最重要的是你设置了它。这确保了每次在数据集上调用`train_test_split`函数时，数据都是相同方式分割的。当你运行并比较许多模型时，这一点很重要。由于数据固有的可变性，你可能会随机测试一个非常容易或非常难以预测的保留集。在这种情况下，你所见证的模型改进（或恶化）并不是因为你做了什么来影响模型。因此，我们想确保每次构建模型时数据都是“随机”以相同方式分割的。经过几分钟的训练，模型将准备好进行预测。然后，是时候评分模型，看看它在预测之前未见过的评论方面做得如何。

## 10.2 评估和调整 Dask-ML 模型

与我们为准备数据所付出的艰辛努力相比，构建模型可能看起来很简单，但我们远未完成。目标始终是产生尽可能精确的模型，为此你必须考虑许多因素。首先，算法的数量是巨大的。仅就分类而言，就有逻辑回归、支持向量机、决策树、随机森林、贝叶斯模型等等。而且，这些模型中的每一个都有几个不同的*超参数*，它们定义了算法对异常值和高度影响点的敏感度。在许多模型和参数的组合中，我们如何确保我们拥有最好的模型呢？答案是通过对任意模型的准确性进行系统性的实验。如果我们有一种方法来评分任意模型的准确性，那么找到最佳模型就可以客观地进行，并且我们可以使用自动化来简化任务。得分最高的模型是*冠军*模型，直到一个新的*挑战者*模型出现并击败它。然后，挑战者成为新的冠军，循环重复。这种冠军-挑战者模型在实践中效果很好，但我们必须从某个地方开始。根据定义，第一个冠军模型的优劣并不重要——它仅仅作为一个基准，用于与潜在的挑战者进行比较。因此，从简单的模型开始，例如逻辑回归，并使用所有默认值是完全可行的。

### 10.2.1 使用评分方法评估 Dask-ML 模型

一旦我们建立了一个基线，我们就可以将其与使用不同算法或不同超参数集的更复杂的模型进行对比。幸运的是，每个 scikit-learn 算法，以及通过扩展每个 Dask-ML 算法，都附带了一个 `score` 方法。`score` 方法根据算法类型计算一个广泛接受的评分指标。例如，当调用 `score` 方法时，分类算法计算分类准确度评分。这个评分表示正确分类预测的百分比，范围在 0 到 1 之间，分数越高表示越准确。一些数据科学家更喜欢使用其他评分，如 F1 准确度评分，但每种评分方法的优缺点对于这个练习来说并不重要。你应该始终选择与你的解决方案需求最匹配的评分指标，并且了解不同的评分方法是非常好的主意。既然我们已经训练了一个基线逻辑回归模型，让我们看看它的表现如何。

列表 10.9 评分逻辑回归模型

```
lr.score(X_test, y_test).compute()

#Produces the following output:
# 0.79629173556626676 
```

如您所见，评分模型的代码非常简单。在我们将 `X` 和 `y` 的训练版本传递给 `fit` 方法时，我们将 `X` 和 `y` 的测试版本传递给 `score` 方法。一行代码就可以生成使用 `X_test` 中包含的特征的预测，并将预测与 `y_test` 中包含的实际值进行比较。我们的基线模型正确分类了测试集中 79.6% 的评论。这是一个不错的开始！现在，既然我们已经有了基线，我们可以尝试使用挑战者模型来超越它。在您的工作过程中，请记住，完美的分类评分不太可能实现。我们在这里的目标不是找到一个 100% 完美的模型，而是要做出有意识、可衡量的进步，并使用客观标准在时间、数据质量等约束条件下找到最好的模型。

### 10.2.2 使用 Dask-ML 构建朴素贝叶斯分类器

让我们看看我们的逻辑回归模型与朴素贝叶斯分类器的表现如何。朴素贝叶斯是文本分类中常用的算法，因为它是一个简单的算法，即使在小型数据集上也有相当好的预测能力。这里只有一个问题：在 Dask-ML API 中没有朴素贝叶斯分类器类。然而，我们仍然可以使用 Dask 来训练一个朴素贝叶斯分类器！不，我们不是从头开始构建算法。相反，我们可以使用 Dask-ML 的一个接口，即 scikit-learn 的增量包装器。增量包装器允许我们只要算法实现了 `partial_fit` 接口，就可以使用 Dask 来使用任何 scikit-learn 算法。

越来越多的 scikit-learn 算法支持这个接口，因为对大型数据集的批量学习越来越感兴趣。朴素贝叶斯算法属于支持批量学习的算法组，因此它们可以很容易地与 Dask 一起使用以并行化训练。让我们看看这会是什么样子。

列表 10.10 使用 Incremental 包装器训练朴素贝叶斯分类器

```
from sklearn.naive_bayes import BernoulliNB    ①  
from dask_ml.wrappers import Incremental

nb = BernoulliNB()

parallel_nb = Incremental(nb)    ②  

with ProgressBar():
 parallel_nb.fit(X_train, y_train, classes=[0,1])    ③   
```

列表 10.10 中的代码在很大程度上与 列表 10.8 中的代码相同，除了这次我们导入了一个来自 scikit-learn 的算法而不是 Dask-ML。要使用 Dask 的算法，我们只需像平常一样创建估算器对象，然后将其包装在 Incremental 包装器中。Incremental 包装器本质上是一个辅助函数，它告诉 Dask 估算器对象，以便它可以将其传递给工作节点进行训练。模型的拟合过程与平常一样，只有一个关键例外：我们必须提前指定有效的目标类别。由于我们的数据集中只有两种可能的输出，即正例和负例，分别编码为 1 和 0，我们只需将它们作为一个列表传递。代码应该只需几秒钟就能运行；然后我们可以评分模型，看看它是否优于逻辑回归。

列表 10.11 评分 Incremental 包装的模型

```
parallel_nb.score(X_test, y_test)

#Produces the following output: 0.78886817014389754 
```

奇怪的是，与 Dask-ML 算法的 `score` 方法不同，Incremental 的 `score` 方法不是惰性的，所以我们不需要调用 `compute`。看起来朴素贝叶斯模型的表现与逻辑回归模型相似，但其评分大约比逻辑回归差 1%——这意味着逻辑回归目前仍然是我们的冠军。我们应该继续尝试其他算法作为潜在的挑战者，但我们将暂时留出时间来讨论我们应该实验的其他元素：超参数调整。

### 10.2.3 自动调整超参数

如前所述，大多数算法都有一些超参数，这些参数控制着算法的行为。虽然默认值通常由算法的作者选择以提供最佳的一般性能，但通常可以通过调整超参数以更好地适应训练数据来获得一些额外的准确度提升。手动调整超参数可能是一个高度重复和单调的过程，但多亏了 scikit-learn 和 Dask-ML API，我们可以自动化很多这样的工作。例如，我们可能想评估改变逻辑回归中几个超参数对结果的影响。使用名为 `GridSearchCV` 的“元估算器”，我们可以指示 Dask-ML 尝试许多不同的超参数组合，并以冠军挑战者的方式自动将模型相互对抗。使用起来非常简单，您将在下一代码示例中看到。

列表 10.12 使用 `GridSearchCV` 调整超参数

```
from dask_ml.model_selection import GridSearchCV

parameters = {'penalty': ['l1', 'l2'], 'C': [0.5, 1, 2]}    ①  

lr = LogisticRegression()
tuned_lr = GridSearchCV(lr, parameters)    ②  

with ProgressBar():
    tuned_lr.fit(X_train, y_train) 
```

`GridSearchCV` 对象的行为类似于增量包装器。就像之前一样，我们可以取任何算法，例如 Dask-ML 的逻辑回归，并将其包装在 `GridSearchCV` 中。我们还需要另一个元素，即包含我们想要网格搜索尝试的参数及其可能值的字典。正如列表 10.12 所示，我们正在让网格搜索改变两个参数：`penalty` 参数和 C 系数。与每个参数名称关联的值是要尝试的值的列表。

您可以通过在字典中包含任何参数来将其包括在网格搜索中。scikit-learn 的 API 文档列出了每个算法的所有参数及其示例值，因此您可以使用它作为选择要调整的参数的参考。需要注意的是，`GridSearchCV` 是一种“暴力”类型的算法——这意味着它将尝试您传递给它的所有参数组合。在列表 10.12 中，我们提供了两个惩罚参数的选择和三个 C 系数的选项。这意味着总共将构建六个模型，每个模型代表不同的参数组合。请小心不要选择太大的搜索空间，否则网格搜索完成所需的时间可能会变得过长。然而，`GridSearchCV` 与 Dask 的扩展性相当好。每个模型都可以在单独的工人上构建，这意味着通过部署到集群和/或增加工人的数量来减少网格搜索时间并不困难。一旦网格搜索完成，您可以看到每个模型的报告，包括其测试分数和训练所需的时间。要查看结果，我们将运行以下代码。

列表 10.13 查看 `GridSearchCV` 的结果

```
import pandas as pd
pd.DataFrame(tuned_lr.cv_results_) 
```

完成的 `GridSearchCV` 对象有一个名为 `cv_results_` 的属性，它是一个测试指标的字典。当以 Pandas DataFrame 的形式显示时，它更容易阅读，因此我们将它放入 DataFrame 并打印结果。它应该看起来像图 10.6。

![c10_06.png](img/c10_06.png)

图 10.6 `GridSearchCV` 的结果

在图 10.6 中，我们可以看到`GridSearchCV`过程中发生的一系列指标。其中最感兴趣的四个列是测试分数列。这显示了每个模型在不同数据分割上的表现情况。有趣的是，具有`1`的 C 系数和`L2`惩罚的模型表现最佳（与几个其他 C 系数组合并列）。这些恰好是逻辑回归的默认值，因此在这种情况下，超参数调整并没有找到比基线模型表现更好的模型修改。如果你对每个算法的默认值感兴趣，可以在 scikit-learn 文档中找到。默认值通常在大多数情况下都能很好地拟合，但检查超参数调整是否能挤出任何改进也从未有过害处。为了使我们的搜索全面，我们希望对每个尝试的不同算法（如朴素贝叶斯）也进行超参数调整。通过本节中介绍的技术和代码片段，你应该能够构建一个自动化的管道，尝试许多算法和超参数的组合！另外，需要注意的是，我们可以使用冠军挑战者模型来评估新数据和特征的价值。例如，如果我们把我们的语料库从 100 个单词增加到 150 个单词，模型会提高多少准确性？通过目标实验，我们可以回答所有这些问题，并最终得到我们能够生产的最佳模型。然而，目前，我们的原始逻辑回归在预测评论情感方面做得最好。我们应该期待能够向我们的模型提供之前未见过的新的评论，并且平均来说，能够以大约 80%的准确性正确预测它们是正面还是负面体验。

## 10.3 持久化 Dask-ML 模型

本章我们将简要讨论的最后一件事是持久化训练好的 Dask-ML 模型，以便它可以被发布或部署到其他地方。对于许多数据科学项目来说，产生的模型，例如我们的分类模型，旨在在应用程序的某个地方使用，以进行预测或推荐。尽管产生模型可能需要巨大的计算能力，但产生可以在用户界面应用程序中展示的预测通常需要较少的计算能力。

许多数据科学工作流程包括启动一个大型且强大的集群来处理数据并生成模型，将模型发布到如 Amazon S3 这样的存储库，关闭集群以节省成本，并通过成本较低、性能较弱的机器（如 Web 服务器）公开模型。这很有道理，因为预测模型的大小通常只有几千字节到几兆字节，而用于训练模型的训练数据可能达到千兆字节或更多。我们可以使用二进制序列化库来帮助我们保存从所有数据中学到的知识——即生成的预测模型——并将其持久化到磁盘，以便下次使用时无需从头开始重建。

Python 内置了一个名为 `pickle` 的二进制序列化库，它允许我们将内存中的任何 Python 对象保存到磁盘。稍后通过从磁盘读取并重新加载到内存中反序列化该对象，可以忠实地重建对象，使其状态与保存到磁盘时的状态一致。这也意味着一个 Python 对象可以在一台机器上创建，序列化，通过网络传输，然后由另一台机器反序列化和使用。实际上，这正是 Dask 在集群中向不同的工作节点发送数据和任务的方式！

幸运的是，这个过程也非常简单。唯一的要求是加载序列化对象的机器必须拥有该对象使用的所有 Python 库。例如，如果我们序列化了一个 Dask DataFrame，我们就不能在未安装 Dask 的机器上加载它；尝试加载文件时会遇到 ImportError。除此之外，它非常简单。对于这个例子，我们将使用一个名为 `dill` 的库，它是 `pickle` 库的包装器。Dill 对复杂数据结构（如 JSON 和嵌套字典）的支持更好，而 Python 内置的 `pickle` 库有时会有问题。将我们的模型写入磁盘非常简单。例如，下面是如何将朴素贝叶斯分类器写入磁盘的方法。

列表 10.14 将朴素贝叶斯分类器写入磁盘

```
import dill
with open('naive_bayes_model.pkl', 'wb') as file:
    dill.dump(parallel_nb, file) 
```

这就是全部内容。`dump` 函数将你传递给它的对象序列化，并将其写入你指定的文件句柄。在这里，我们打开了一个名为 naïve_bayes_model.pkl 的新文件的句柄，因此数据将被写入该文件。由于 pickle 文件是二进制文件，我们需要始终在文件句柄中使用 `b` 标志来表示文件应以二进制模式打开。读取模型文件也非常简单。

列表 10.15 从磁盘读取朴素贝叶斯分类器

```
with open('naive_bayes_model.pkl', 'rb') as file:
   nb = dill.load(file)
nb.predict(np.random.randint(0, 2,(100, 100)))

#Produces the following output:
# array([0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1]) 
```

如 列表 10.15 所示，我们只需使用 `load` 函数读取文件。我们不需要使用训练模型时使用的任何数据——模型对象是完全自包含的。为了展示其生成预测的能力，我们通过生成一些随机的二进制向量输入了一些虚拟数据。不出所料，我们得到了一个预测数组。

我希望您现在已经对使用 Dask-ML 的便捷性有了认识，一旦您投入了艰苦的工作来准备数据！在下一章中，我们将通过探索如何在集群模式下使用 Dask 以及如何使用 AWS 部署 Dask 来结束我们的旅程。

## 摘要

+   二进制向量化用于将文本块中单词的存在与某些预测器（例如，情感）相关联。

+   机器学习使用统计和数学方法来寻找与特征（输入）相关的预测器（输出）的模式。

+   应该将数据分成训练集和测试集，以避免过拟合。

+   当试图决定使用哪种模型时，选择一些错误度量，并使用冠军挑战者方法根据您选择的度量客观地找到最佳模型。

+   您可以使用 `GridSearchCV` 自动化选择和调整您的机器学习模型的流程。

+   训练好的机器学习模型可以使用 dill 库保存，以便稍后用于生成预测。

# 11

缩放和部署 Dask

**本章涵盖**

+   使用 Docker 和弹性容器服务在 Amazon AWS 上创建 Dask 分布式集群

+   使用 Jupyter Notebook 服务器和弹性文件系统在 Amazon AWS 中存储和访问数据科学笔记本和共享数据集

+   使用分布式客户端对象将作业提交到 Dask 集群

+   使用分布式监控仪表板监控集群上作业的执行

到目前为止，我们一直在本地模式下使用 Dask。这意味着我们要求 Dask 执行的所有操作都是在单个计算机上完成的。在本地模式下运行 Dask 对于原型设计、开发和临时探索非常有用，但我们仍然可以迅速达到单台计算机的性能限制。正如第一章中我们假设的厨师需要召集援兵以便在晚餐服务前准备好厨房一样，我们也可以配置 Dask 将工作分散到多台计算机上以更快地处理大型作业。这在时间受限的生产系统中尤为重要。因此，在生产中通常会将 Dask 扩展到集群模式运行。

![c11_01.eps](img/c11_01.png)

图 11.1 本章将涵盖工作流程的最后几个元素：部署和监控。

图 11.1 显示我们已经到达了工作流程的最后一部分：部署和监控。虽然在设计解决方案时提前规划总是好的，但最终版本与最初设想非常接近的情况相当罕见。这就是为什么部署和监控在我们的工作流程中排在最后。一旦你对解决一个问题的必要数据有了很好的了解，数据的量，以及你或你的应用程序必须多快提供问题的答案，你就可以开始规划你需要哪些资源来托管你的最终解决方案。这些考虑通常在解决方案的原型设计阶段确定。幸运的是，Dask 旨在使从笔记本电脑上的原型到集群上的完整应用程序的过渡尽可能无缝。事实上，无论调度器是在本地模式还是集群模式下运行，对其他所有内容都是透明的。这意味着你写的任何 Dask 代码——以及由此关联的过去 10 章中我们涵盖的所有代码——都可以在笔记本电脑和任何大小的集群上运行，无需修改。

话虽如此，亲眼看到如何设置、维护和监控一个 Dask 集群仍然很有价值。在本章中，我们将指导您如何使用 Amazon AWS 设置一个集群，您可以用它作为私有沙盒。选择 AWS 进行这项练习是因为它是一个非常受欢迎的云计算平台，拥有支持性的社区、大量的学习资源和慷慨的账户层级，允许您免费实验 AWS。Dask 同样适合在 Microsoft Azure 或 Google Cloud Platform 等其他云计算平台上运行，当然，也可以在私有服务器农场上运行。虽然这项练习也将提供一些关于 AWS 和 Docker 的好手头经验，但重点将主要放在 Dask 上。我们只会涵盖您需要知道的基本 AWS 和 Docker 知识，以便将集群启动并运行。我们还将查看一些通用的故障排除步骤，如果您在 AWS 和 Docker 遇到问题，可以采取这些步骤。然而，它们各自都是庞大的主题，在这里深入探讨它们并不实用。

## 11.1 在 Amazon AWS 上使用 Docker 构建 Dask 集群

在我们开始之前，我们将介绍一些基本术语，并查看我们将在 AWS 中创建的架构。

![c11_02.eps](img/c11_02.png)

图 11.2 我们 Dask 分布式集群的架构图

如您在图 11.2 中看到的，该系统有四个不同的元素：客户端、笔记本服务器、调度器和工作者。这四个元素各自扮演不同的角色：

+   *调度器*——通过笔记本服务器从客户端接收作业，将待做的工作分割，并协调工作者完成作业

+   *工作者*——从调度器接收任务并计算它们

+   *Jupyter Notebook 服务器*——提供一个前端，允许用户运行代码并将作业提交到集群

+   *客户端*——向用户显示结果

### 11.1.1 开始

在本地模式下，所有元素都在同一台计算机上运行，默认情况下工作进程的数量与 CPU 核心数相对应。在集群模式下，我们将配置每个元素在单独的计算机上运行。我们还将获得动态增加或减少工作进程数量的自由，这使我们能够根据需要扩展集群。但是，由于所有这些元素都将驻留在不同的计算机上，我们必须考虑一些新事物：数据必须位于一个所有工作进程都可以访问的共享位置，并且所有工作进程都必须安装正确的 Python 包。第一个考虑因素很简单——我们将设置一个共享文件系统，每个工作进程都可以访问，然后将数据放在那里。第二个考虑因素在历史上处理起来有点棘手。例如，如果我们想在集群上运行第九章中的代码，该代码使用 NLTK（自然语言工具包）过滤掉所有停用词，我们必须确保集群中的每个工作进程都已安装 NLTK，并且已下载停用词数据。如果我们集群中的工作进程数量不多，手动操作可能不成问题，但如果我们需要将集群扩展到 10,000 个工作进程，逐个配置工作进程将花费非常长的时间。这正是 Docker 变得极其有用的地方。Docker 本质上允许我们创建一个蓝图，称为*镜像*，它包含数据和构建一个系统相同副本的指令。这个镜像可以在*容器*内部启动，成为一个完全功能化的自包含系统，就像虚拟机一样。这个镜像可以部署到 Amazon Elastic Container Service (ECS)以启动数百或数千个工作进程，只需按一下按钮，所有工作进程都具有相同的配置和软件。在本章的后面部分，我们将构建一个包含运行 Dask 工作进程所需的所有软件以及所有必要的 Python 包的 Docker 镜像。我们还将为调度器和笔记本服务器做同样的事情。本节的整体目标包含在这个场景中：

> 设置一个包含八个弹性容器服务实例的 Amazon AWS 环境，并使用预构建的 Dask Docker 镜像部署 Dask 集群。

要跟随示例进行操作，您需要在您的机器上下载并安装 Docker 的最新版本，请访问[www.docker.com/get-started](http://www.docker.com/get-started)。这将允许您构建我们将部署到 Amazon ECS 的镜像。您还需要根据[`aws.amazon.com/free`](https://aws.amazon.com/free)上的说明创建一个 AWS 账户。请注意，这项练习旨在保持在 AWS 免费层级的限制内；然而，亚马逊要求您在激活账户之前提供支付信息，并且您必须遵循练习结束时的清理说明，以避免账户费用。如果您超出 AWS 免费层级的限制，我们使用的资源非常便宜，因此您将承担的费用非常低。您还需要一个 SSH 客户端。如果您使用的是 macOS 或基于 Unix/Linux 的操作系统，SSH 客户端应该已经预安装在您的系统上。但是，如果您使用的是 Windows，您将需要下载一个 SSH 客户端，例如 PuTTY([`docs.aws.amazon.com/AWSEC2/latest/UserGuide/putty.html`](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/putty.html))。最后，按照[`aws.amazon.com/cli`](https://aws.amazon.com/cli)上的说明安装 AWS 命令行界面（CLI）工具。一旦您完成设置，我们将遵循七个步骤来设置集群：

1.  创建一个安全密钥。

1.  创建 ECS 集群。

1.  配置集群的网络。

1.  在弹性文件系统（EFS）中创建一个共享数据驱动器。

1.  在弹性容器仓库（ECR）中为 Docker 镜像分配空间。

1.  构建和部署调度器、工作节点和笔记本服务器的镜像。

1.  连接到集群。

### 11.1.2 创建安全密钥

首先，登录到 AWS 控制台。您应该会看到一个类似于图 11.3 的屏幕。

![c11_03.png](img/c11_03.png)

图 11.3 AWS 控制台主页

我们需要做的第一件事是创建一个安全密钥，稍后我们将使用它来在部署 Docker 镜像时验证 AWS。为此，将鼠标悬停在右上角靠近铃铛图标处的账户名称上，如图图 11.4 所示。

点击“我的安全凭证”，您将被带到“您的安全凭证”页面。如果您收到一个警告消息弹出窗口，如图图 11.5 所示，请选择继续到安全凭证。

![c11_04.png](img/c11_04.png)

图 11.4 账户控制菜单

![c11_05.png](img/c11_05.png)

图 11.5 安全警告消息

点击访问密钥下拉区域。如果您有任何现有的密钥，可以选择删除来移除它们。然后，点击创建新访问密钥。您应该会看到一个类似于图 11.6 的对话框，其中包含您的新访问密钥和秘密访问密钥（图 11.6 中的密钥已被屏蔽以保障安全——您将在屏幕上的对话框中看到您实际生成的密钥）。点击下载密钥文件以下载包含这两个值的 CSV 文件。如果您愿意，可以截图，因为我们稍后会使用这些密钥。跟踪您的秘密访问密钥并保持其安全非常重要。如果您丢失了它（您将不得不创建一个新的密钥），并且如果它落入错误的手中，它可能会被用来危害您的 AWS 账户。把它当作密码或信用卡号码一样对待。

![c11_06.png](img/c11_06.png)

图 11.6 创建访问密钥对话框

现在您已经创建了一个安全密钥，下一步是创建 ECS 集群。

### 11.1.3 创建 ECS 集群

在云中工作的时候，通常谈论的是“计算资源”而不是物理计算机。这是因为当在云中请求服务器时，它们很少是仅用于您个人使用的专用物理机器。相反，它们是运行在由许多其他云客户共享的庞大服务器集群上的虚拟机，称为*实例*。然而，从所有目的和意义上讲，它们看起来像是独立的物理机器。每个实例都有自己的独立 IP 地址、文件系统空间等等。在 AWS 中，通过弹性计算云（EC2）请求计算资源——这项服务允许您创建和拆除虚拟服务器，可以用来托管任何您想要的东西。ECS 允许您在 EC2 实例上运行容器中的 Docker 镜像。对我们来说，这很有益处，因为我们不需要登录到每个 EC2 实例并手动配置它。我们可以简单地使用 EC2 实例来运行我们将在本章稍后构建的预配置 Docker 镜像的副本。

由于许多用户已经接受了使用 Docker 进行云部署的便捷性，亚马逊简化了请求 EC2 实例并为其配置 Docker 的过程，将其整合到一个设置向导中。我们稍后将逐步通过这个向导。首先，我们需要创建一个 SSH 密钥，我们将将其关联到 EC2 实例上。这将允许您使用 SSH 登录到 EC2 实例，我们在后续过程中需要这样做。首先，在 AWS 控制台中滚动到服务菜单，然后在计算部分选择 EC2。图 11.7 显示了菜单中可以找到 EC2 链接的区域。

![c11_07.png](img/c11_07.png)

图 11.7 导航到 EC2 仪表板。

一旦到达 EC2 仪表板，点击类似于图 11.8 的区域，上面写着“0 密钥对”。

![c11_08.png](img/c11_08.png)

图 11.8 导航到密钥对视图

接下来，点击如图图 11.9 所示的创建密钥对按钮。

![c11_09.png](img/c11_09.png)

图 11.9 选择创建密钥对。

当提示为密钥对命名时，键入`dask-cluster-key`并点击创建。这将创建密钥对并将其副本下载到您的下载文件夹中。它应该命名为 dask-cluster-key.pem.txt。将其重命名为 dask-cluster-key.pem 并将其放在安全的地方。这也是一个私钥文件；您应该保护它，因为它可以用来访问您的 EC2 实例。

现在我们已经创建了密钥对，我们可以创建 ECS 集群。返回 AWS 控制台顶部的左侧服务菜单，并在计算菜单下选择 ECS。一旦看到 ECS 的欢迎屏幕，点击屏幕左侧边缘 Amazon ECS 菜单下的集群菜单选项。现在您应该看到一个类似于图 11.10 的屏幕。

![c11_10.png](img/c11_10.png)

图 11.10 Amazon ECS 集群管理屏幕

在屏幕左上角点击蓝色创建集群按钮。这将启动 ECS 创建集群向导。当提示选择集群模板时，选择 EC2 Linux + Networking，如图图 11.11 所示。

![c11_11.png](img/c11_11.png)

图 11.11 ECS 创建集群向导步骤 1

点击下一步以进入配置集群屏幕。在集群名称框中为您的集群输入一个名称，例如`dask-cluster`。名称不能包含任何空格、大写字母或除破折号以外的特殊字符。在 EC2 实例类型下拉框中选择 t2.micro 实例类型。这是符合 AWS 免费层的实例类型。最后，在实例数量框中输入`8`，并在密钥对下拉框中选择您之前创建的密钥对。其余选项可以保留为默认值。在继续之前，请验证您的配置看起来类似于图 11.12。

一旦验证了配置，点击屏幕底部的完成按钮以创建集群。如果一切输入成功，您将看到启动状态屏幕。此屏幕显示集群请求和构建的进度。一旦蓝色查看集群按钮亮起，集群构建完成。点击屏幕左侧菜单中的集群。这将带您回到集群屏幕，您应该会看到您新构建的集群。您的屏幕应该类似于图 11.13。

![c11_12.png](img/c11_12.png)

图 11.12 集群配置设置

![c11_13.png](img/c11_13.png)

图 11.13 显示新构建集群的集群状态窗口

在此屏幕上需要注意的最重要的事情是屏幕右侧远端显示的容器实例数量。这显示了当前运行并加入集群的 EC2 实例数量。由于我们预定了八个 EC2 实例，您应该看到八个容器实例可用。如果您看不到八个容器实例，请等待几分钟并刷新页面。偶尔需要几分钟的时间才能让 EC2 实例完全启动并连接到集群。

### 11.1.4 配置集群的网络

现在集群已经启动并运行，我们需要配置集群的防火墙规则以允许我们连接到它。为此，我们需要回到 EC2 仪表板。点击“服务”菜单，在“计算”部分下选择 EC2。一旦进入 EC2 仪表板，在“网络与安全”标题下左侧菜单中选择“安全组”，如图 11.14 所示。

![c11_14.png](img/c11_14.png)

图 11.14 显示安全组配置的 EC2 仪表板菜单

在“安全组”页面，找到与您刚刚创建的集群相对应的安全组。组名应该是类似于 EC2ContainerService-<集群名称>-EcsSecurityGroup-xxxxxxxxx 的样子。点击安全组左侧的复选框以选择它。图 11.15 展示了安全组的示例。

![c11_15.png](img/c11_15.png)

图 11.15 ECS 集群的示例安全组

在屏幕的下半部分，选择“入站”选项卡并点击“编辑”按钮。图 11.16 展示了此操作的示例。

![c11_16.png](img/c11_16.png)

图 11.16 入站防火墙规则

首先，创建一条规则以允许从您的 IP 地址进行入站 SSH 连接。这将允许您登录到集群中的 EC2 实例。在“类型”列下选择 SSH，在“来源”列下选择“我的 IP”。您还可以为防火墙规则输入可选的描述。图 11.17 展示了此配置的示例（注意：您的 IP 地址将与图中列出的 IP 地址不同）。

![c11_17.png](img/c11_17.png)

图 11.17 示例 SSH 防火墙规则

需要配置的下一条规则是允许所有 EC2 实例之间进行通信。例如，Dask 调度器需要能够与工作节点通信以分发指令。再次点击“添加规则”，在“类型”列中选择“所有 TCP”，在“来源”列中选择“自定义”。在您选择“自定义”的下拉框旁边，开始键入 EC2（使用大写字母）。将出现一个下拉列表，其中列出了安全组，如图 11.18 所示。

![c11_18.png](img/c11_18.png)

图 11.18 从安全组创建入站规则

从下拉列表中选择 ECS 集群安全组。最后，我们还需要为 Jupyter Notebook 服务器以及 Dask 诊断页面打开端口。图 11.19 显示了创建两个附加规则的相关配置。

![c11_19.png](img/c11_19.png)

图 11.19 Jupyter 和 Dask 诊断的防火墙规则

要创建 Jupyter Notebook 服务器的入站规则，请点击“添加规则”，从“类型”列中选择“自定义 TCP 规则”，在“端口范围”列中输入 `8888`，并从“源”列中选择“我的 IP”。然后，为 Dask 诊断端口创建一个相同的规则。在“端口范围”列中，输入 `8787 – 8789` 而不是 `8888`。一旦创建了所有规则，请点击“保存”按钮。

现在规则已经保存，最好测试一下以确保一切按预期工作。为此，我们首先需要查找您运行中的 EC2 实例之一的 IP 地址或主机名。从 EC2 仪表板中，点击左侧菜单下“实例”标题下的“实例”。这将带您到 EC2 实例管理器。在屏幕上，您应该会看到一个当前运行的所有 EC2 实例的列表。这应该类似于 图 11.20。

![c11_20.png](img/c11_20.png)

图 11.20 所有运行中的 EC2 实例列表

在“公共 DNS (IPv4)”列中，复制一个主机名。您选择哪个都无关紧要。

#### 在 MacOS/Linux/Unix 上使用 SSH 进行连接

根据您使用的操作系统，使用以下说明连接到 EC2 实例：

1.  打开一个终端窗口，导航到您存储 dask-cluster-key.pem 文件的文件夹。

1.  如果这是您第一次连接，请通过输入 `chmod 400 dask-cluster-key.pem` 将 PEM 文件设置为只读；否则，您的 SSH 客户端可能不允许您使用密钥文件进行连接。

1.  要连接，请输入 `ssh -i dask-cluster-key.pem ec2-user@<hostname>`；将您从 EC2 实例管理器中复制的 hostname 填入 <hostname> 空间。

1.  如果提示您添加密钥指纹，请输入 `yes`。

1.  如果连接成功，您应该看到一个类似于 图 11.21 的登录屏幕。

1.  如果连接失败，请再次检查 SSH 命令是否输入正确。如果连接问题持续存在，请检查防火墙规则以确保正确的端口已打开。

![c11_21.png](img/c11_21.png)

图 11.21 成功连接到 EC2 实例

#### 在 Windows 上使用 SSH 进行连接

与 MacOS/Linux/Unix 系统不同，Windows 没有内置的 SSH 客户端。Amazon 建议使用名为 PuTTY 的免费 SSH 客户端来连接到 EC2。您可以在 [`docs.aws.amazon.com/AWSEC2/latest/UserGuide/putty.html`](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/putty.html) 找到有关下载和安装 PuTTY 以及使用它连接到您的 EC2 实例的说明。

成功连接到您的 EC2 实例后，您可以暂时断开连接。您将在下一节的末尾重新连接，以便将数据上传到我们即将创建的共享文件系统。关于这一点，请不要费心将您的 EC2 实例的主机名或 IP 地址记录下来。EC2 实例是*短暂的*，这意味着它们的 IP 地址和文件系统内容仅存在于实例的生命周期内。当 EC2 实例被终止时，它们会释放它们的 IP 地址分配，并且实例在重新启动时不太可能收到相同的 IP 地址。通常，每次您需要连接到 EC2 实例时，您都应该使用 EC2 实例管理器来查找其当前的 IP 地址。同样，不要在 EC2 实例上存储您希望长期访问的数据。相反，将您希望持久化的数据放在持久文件系统上，例如我们将在下一节中创建的弹性文件系统共享。

### 11.1.5 在弹性文件系统中创建共享数据驱动器

在离开 EC2 实例管理器之前，您需要从 EC2 实例中获取 VPC ID。VPC ID 由 EC2 用于识别您账户中的云资源。要获取此值，请选择 EC2 实例管理器中的一个实例，并查看窗口的下半部分以找到 VPC ID 值。您应该在这个值在私有 IP 值下方找到，如图 图 11.22 所示。

![c11_22.png](img/c11_22.png)

图 11.22 EC2 实例管理器中的 VPC ID

复制此值，然后点击屏幕左上角的“服务”菜单。在“存储”标题下选择 EFS。您将被带到 Amazon EFS 的欢迎屏幕。点击蓝色的“创建文件系统”按钮以启动 EFS 创建向导。在第一步中，从 VPC 下拉框中选择与您从 EC2 实例中复制的 VPC ID 匹配的 VPC ID。在“创建挂载目标”部分，保留子网列的默认值。但是，清除安全组框。然后，开始键入 `EC2`（使用大写字母）并选择 ECS 集群的安全组 ID（它应该类似于 EC2ContainerService-<cluster name>-EcsSecurityGroup-xxxxxxxxx）。您的屏幕应该类似于 图 11.23。

![c11_23.png](img/c11_23.png)

图 11.23 EFS 文件系统访问配置

点击“下一步”按钮。接受步骤 2 的默认值，然后再次点击“下一步”按钮。最后，在审查屏幕上，点击“创建文件系统”以完成。几分钟后，您应该会看到文件系统已成功创建。在离开页面之前，复制我们刚刚创建的文件系统的 DNS 名称。此值显示在“文件系统访问”标题下，如图 图 11.24 所示。

![c11_24.png](img/c11_24.png)

图 11.24 EFS 的 DNS 名称

现在文件系统已创建，我们需要告诉 EC2 实例在启动时挂载该文件系统，以便您可以使用它进行存储。为此，导航回 EC2 仪表板。在左侧菜单中，点击“自动扩展”下的“启动配置”。启动配置管理器应显示并看起来类似于 图 11.25。

![c11_25.png](img/c11_25.png)

图 11.25 启动配置管理器

选择启动配置（应该只有一个），点击“操作”按钮，然后选择“复制启动配置”。将出现复制启动配置向导。在屏幕顶部边缘点击 3. 配置详细信息，并展开高级详细信息部分。您的屏幕应该看起来类似于 图 11.26。

在“名称”字段中为您的新的启动配置提供一个独特的名称。同时，确保在“ IAM 角色”下拉框中选中了 ecsInstanceRole。否则，EC2 实例在重启后无法与 ECS 通信。在“用户数据”字段中，将 列表 11.1 的内容复制到文本框中。

![c11_26.png](img/c11_26.png)

图 11.26 启动配置详细信息

列表 11.1 启动配置的用户数据

```
Content-Type: multipart/mixed; boundary="==BOUNDARY=="
MIME-Version: 1.0

--==BOUNDARY==
Content-Type: text/cloud-boothook; charset="us-ascii"

# Install nfs-utils
cloud-init-per once yum_update yum update -y
cloud-init-per once install_nfs_utils yum install -y nfs-utils

# Create /efs folder
cloud-init-per once mkdir_efs mkdir /efs

# Mount /efs
cloud-init-per once mount_efs echo -e '**<your filesystem DNS name>**:/ /efs nfs4 nfsvers=4.1,rsize=1048576,wsize=1048576,hard,timeo=600,retrans=2 0 0' >> /etc/fstab
mount -a

--==BOUNDARY==
Content-Type: text/x-shellscript; charset="us-ascii"

#!/bin/bash
echo ECS_CLUSTER=**<your ecs cluster name>** >> /etc/ecs/ecs.config
echo ECS_BACKEND_HOST= >> /etc/ecs/ecs.config
--==BOUNDARY==-- 
```

在 EFS 确认屏幕上出现 <your filesystem DNS name> 的位置，填写您复制的文件系统 DNS 名称，并在出现 <your ecs cluster name> 的位置填写您的 ECS 集群名称（除非您选择了不同的名称，否则应该是 dask-cluster）。这些数据本质上告诉 EC2 实例在启动时配置自己以挂载您在前面章节中创建的 EFS 文件系统。完成添加用户数据到配置后，点击“跳过预览”，然后点击“创建启动配置”。当提示选择密钥对时，选择您之前生成的 dask-cluster-key。勾选复选框并点击“创建启动配置”。图 11.27 显示了此对话框。

![c11_27.png](img/c11_27.png)

图 11.27 密钥对确认

启动配置创建完成后，点击“关闭”按钮。然后，在左侧菜单中，点击“自动扩展”下的“自动扩展组”。现在我们需要配置 EC2 实例使用新的启动配置。选择在创建 ECS 集群时自动创建的自动扩展组（应该只有一个），然后点击“编辑”按钮。您的自动扩展组管理器屏幕应该看起来类似于 图 11.28。

![c11_28.png](img/c11_28.png)

图 11.28 自动扩展组管理器

在编辑详细信息对话框中，将启动配置下拉菜单更改为您刚刚创建的启动配置。您的屏幕应该类似于图 11.29。此配置非常重要——它控制有多少个 EC2 实例是 ECS 集群的一部分。我们应该有与 Dask 集群中我们想要的工人数量相等的实例数量，再加上一个用于托管调度器的一个实例，以及一个用于托管笔记本服务器的另一个实例。在集群中有八个实例的情况下，我们将能够拥有六个工人、一个调度器和一台笔记本服务器。如果您想要 100 个工人，我们需要 102 个实例。完成自动扩展组的配置后，点击保存按钮。

![c11_29-R.png](img/c11_29-R.png)

图 11.29 自动扩展组配置

由于启动配置仅在 EC2 实例启动时运行，我们需要终止并重新启动当前运行的 EC2 实例，以便我们的配置更改生效。为此，返回到 EC2 实例管理器。然后，选择所有当前处于运行状态的实例，点击操作按钮，选择实例状态，然后选择终止。您的屏幕应该类似于图 11.30。

![c11_30.png](img/c11_30.png)

图 11.30 将 EC2 实例轮换以应用新的启动配置

当提示您是否确定要终止实例时，点击是，终止。几秒钟后，您应该看到实例从绿色运行状态变为琥珀色关闭状态，最终变为红色已终止状态。大约 5-10 分钟后，您应该看到八个新的 EC2 实例启动并变为绿色运行状态。实例重启后，返回到 ECS 仪表板，并确保您的 ECS 集群现在显示八个连接的 ECS 容器实例。如果您看到零个连接的 ECS 容器实例并且已经等待至少 15 分钟，请仔细检查您的启动配置是否存在配置错误。特别注意 IAM 角色必须设置为 ecsContainerInstance，以避免权限问题，防止实例与集群关联！

一旦 EC2 实例成功重启，我们需要通过上传一些数据来测试 EC2 实例与 EFS 之间的连接。为此，返回到 EC2 实例管理器，并复制正在运行的 EC2 实例的主机名或 IP 地址。然后，在第十一章文件中找到 arrays.tar 文件。打开一个终端窗口，并输入`scp -i dask-cluster-key.pem arrays.tar ec2-user@``<hostname>``:/home/ec2-user`。在<hostname>处填写您 EC2 实例的名称。这使用 SCP 应用程序将 arrays.tar 文件上传到您的 EC2 实例上的家目录。您的屏幕应该类似于图 11.31。

![c11_31.png](img/c11_31.png)

图 11.31 使用 SCP 上传数据

数据上传完成后，使用 SSH 连接到 EC2 实例。一旦你登录到 EC2 实例，键入 `tar -xvf arrays.tar` 从 TAR 文件中提取数据。你的屏幕应该类似于 图 11.32。

![c11_32.png](img/c11_32.png)

图 11.32 提取上传的数据

接下来，键入 `rm arrays.tar` 以删除 TAR 文件，然后 `sudo mv * /efs` 将提取的数据移动到你创建的 EFS 卷中。通过键入 `cd /efs`，然后 `ls` 验证数据是否已移动。你应该能看到两个 ZARR 文件。最后，验证数据是否对所有其他 EC2 实例都可用。为此，返回到 EC2 实例管理器，复制一个不同运行中的 EC2 实例的主机名，使用 SSH 连接到它，键入 `cd /efs`，然后 `ls`，并验证你是否仍然可以看到两个 ZARR 文件。无论何时你需要存储可以被所有你的 EC2 实例访问的附加数据，你都可以遵循将数据上传到一个实例并将它移动到 /efs 文件夹的相同模式。

### 11.1.6 在弹性容器仓库中为 Docker 镜像分配空间

到目前为止，我们几乎完成了集群基础设施的构建。在我们能够部署和启动 Dask 集群之前，我们需要做的最后一件事是为我们在下一节中构建的 Docker 镜像分配一些空间。这将使我们能够上传完整的镜像并在 ECS 容器内启动它们。首先，返回到 ECS 仪表板，点击左侧菜单中的仓库。这将带你到弹性容器仓库（ECR）管理员页面。点击屏幕右上角的创建仓库按钮以启动创建仓库向导。我们首先为调度器创建一个仓库。在空白的名称字段中，键入 `dask-scheduler`。你的屏幕应该看起来像 图 11.33。

![c11_33.png](img/c11_33.png)

图 11.33 创建 ECR 仓库

点击创建仓库。一旦你返回到 ECR 管理员页面，重复此过程两次。创建两个名为 dask-worker 和 dask-notebook 的仓库。一旦完成创建仓库，我们现在将构建和部署镜像到集群中。

### 11.1.7 为调度器、工作节点和笔记本构建和部署镜像

我们将从构建和部署调度器镜像开始，因为工作节点和笔记本镜像需要配置为指向集群的 IP 地址，以便集群能够工作。在我们开始之前，请确保 Docker 已安装并正在你的本地机器上运行。同时，请确保你的 AWS CLI 已正确配置，使用你在 11.1.1 节中创建的安全密钥。你可以在 [`docs.aws.amazon.com/cli/latest/userguide/cli-chap-configure.html`](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-configure.html) 找到配置 AWS CLI 的说明。

一旦你验证了所有配置都已设置正确，在章节 11 的文件中找到调度器文件夹，并在终端窗口中导航到它（如果你在运行 Windows，则使用 PowerShell）。在 ECR 管理器页面中，选择 dask-scheduler 存储库，然后点击查看推送命令（View Push Commands）按钮。将显示一个类似于图 11.34 的弹出窗口。

![c11_34.png](img/c11_34.png)

图 11.34 dask-scheduler 的 Docker 推送命令

将此对话框中的命令逐个复制并运行到你的终端或 PowerShell 窗口中。在构建过程中，你应该会看到类似于图 11.35 的内容。根据你的计算机和互联网连接速度，完成可能需要几分钟。

![c11_35.png](img/c11_35.png)

图 11.35 构建 dask-scheduler 图像

构建完成后，你可以通过点击 dask-scheduler 存储库来验证图像是否已上传。你应该看到一个类似于图 11.36 的页面。

现在图像已上传到 ECR，我们需要告诉 ECS 如何在容器中启动它。这是通过创建一个 ECS 任务定义来完成的。在我们离开 ECR 管理器页面之前，复制 dask-scheduler 图像的 Image URI 列中的值。我们很快就需要这个值。

![c11_36-R.png](img/c11_36-R.png)

图 11.36 验证图像存在于 ECR 中

要为调度器图像创建任务定义，点击 ECR 管理器页面左侧菜单中的任务定义（Task Definitions）。你将被带到 ECS 任务定义管理器页面。点击蓝色的创建新任务定义（Create a New Task Definition）按钮以启动创建任务定义向导。在第一页，选择 EC2 作为启动类型，如图图 11.37 所示。

点击下一步（Next Step）。在下一页，在任务定义名称（Task Definition Name）字段中输入`dask-scheduler`。将网络模式（Network Mode）下拉菜单更改为主机（Host）。你的屏幕应该类似于图 11.38。

![c11_37.png](img/c11_37.png)

图 11.37 选择调度器图像的启动类型兼容性

![c11_38.png](img/c11_38.png)

图 11.38 任务定义配置

将其他设置保留为默认值。向下滚动，直到看到卷（Volumes）标题，然后点击添加卷（Add Volume）。你会看到一个对话框出现以添加卷。在名称（Name）字段中输入`efs-data`，在源路径（Source Path）字段中输入`/efs`。你的屏幕应该看起来像图 11.39。

![c11_39.png](img/c11_39.png)

图 11.39 卷配置

点击“添加”按钮返回任务定义配置页面。接下来，在“容器定义”标题下点击“添加容器”按钮。在“容器名称”字段中，输入`dask-scheduler`。然后，将您从 ECR 管理器页面复制的镜像 URI 粘贴到“镜像”文本框中。接下来，将内存限制更改为软限制 700 MiB。最后，添加 TCP 端口 8786 和 8787 的主机和容器端口映射。您的屏幕应类似于图 11.40。

![c11_40.png](img/c11_40.png)

图 11.40 dask-scheduler 的容器配置

滚动到“存储和日志”部分，并配置挂载点以匹配图 11.41。

勾选标有“自动配置 CloudWatch 日志”的复选框，并保留默认设置。您的屏幕应类似于图 11.42。

![c11_41.png](img/c11_41.png)

图 11.41 挂载点配置

![c11_42.png](img/c11_42.png)

图 11.42 日志设置

最后，点击“添加”以完成将容器添加到任务定义中。现在，您的屏幕应类似于图 11.43。

点击“创建”以完成创建任务定义，并观察任务定义是否创建成功。我们现在有一个模板，我们可以用它来启动 dask-scheduler 镜像的副本！现在我们只需要启动它。为此，我们必须创建一个与任务定义绑定的 ECS *服务*。首先，导航回 ECS 任务定义管理器页面。然后，选中 dask-scheduler 任务定义旁边的复选框，点击“操作”按钮，并选择“创建服务”。这将启动创建服务向导。

首先，选择“EC2”作为启动类型。接下来，在“服务名称”字段中输入`dask-scheduler`。然后，在“任务数量”字段中输入`1`，并从放置模板下拉菜单中选择“每主机一个任务”。您的屏幕应类似于图 11.44。

点击“下一步”按钮。在下一页，取消勾选“启用服务发现集成”旁边的复选框。保留其他设置作为默认设置。点击“下一步”。保留设置并点击“下一步”。最后，在审查屏幕上，点击“创建服务”。您将被带到启动状态屏幕。点击“查看服务”按钮，将被带到集群状态屏幕。现在，您的屏幕应类似于图 11.45。

![c11_43.png](img/c11_43.png)

图 11.43 完整容器配置

![c11_44.png](img/c11_44.png)

图 11.44 dask-scheduler 的服务配置

![c11_45.png](img/c11_45.png)

图 11.45 dask-cluster 的状态

要获取有关 dask-scheduler 服务的更多信息，请单击蓝色的 dask-scheduler 链接。这将带您到服务状态页面。几分钟之后，您应该会注意到有一个正在运行的任务，类似于图 11.46。

![c11_46.png](img/c11_46.png)

图 11.46 运行任务的示例

如果服务处于挂起状态，请等待几分钟并刷新页面。有时 ECS 设置镜像可能需要几分钟时间。一旦任务处于运行状态，点击任务列下的链接以查看任务详情。在任务详情页面上，您将看到一个名为 EC2 实例 ID 的字段旁边的链接。点击该链接将被带到 EC2 实例管理器。这就是 dask-scheduler 容器正在运行的 EC2 实例！公共 DNS 名称和公共 IP 可以用来从 AWS 外部连接到调度器，例如您想登录到监控仪表板时。请记下公共 DNS 名称，因为我们将在将工作节点连接到集群后打开诊断仪表板。此信息的示例显示在图 11.47 中。

![c11_47.png](img/c11_47.png)

图 11.47 EC2 实例的示例 IP 和 DNS 信息

现在我们已准备好部署 dask-worker 和 dask-notebook 的镜像！为此，按照您部署和启动 dask-scheduler 镜像时遵循的相同步骤，分别使用工作节点和笔记本文件夹中的 Dockerfile。然而，在创建每个任务的定义和服务时，请注意配置中的几个例外：

+   **对于 dask-worker 镜像**

+   在添加容器屏幕上的端口映射应设置为 8000 tcp，而不是 8786 tcp 和 8787 tcp。

+   在创建服务向导的第 1 步屏幕上的任务数量字段应设置为**6**，而不是 1。

+   **对于 dask-notebook 镜像**

+   在创建任务定义向导的第 2 步屏幕上的网络模式下拉框应设置为默认值，而不是主机模式。

+   在添加容器屏幕上的端口映射应设置为 8888 tcp，而不是 8786 tcp 和 8787 tcp。

一旦您已验证您有一个正在运行的 dask-scheduler 服务实例、一个正在运行的 dask-notebook 服务实例以及六个正在运行的 dask-worker 服务实例，我们就可以连接到集群并开始运行一些作业。

### 11.1.8 连接到集群

dask-notebook 映像包含一个 Jupyter Notebook 服务器，我们将使用它来与我们的 Dask 集群交互。当 Dask 以集群模式运行时，它还提供一些额外的诊断工具，这些工具显示了工作负载如何在集群中分布。这有助于查看是否有工作节点卡住，或一般跟踪作业的进度。在连接到笔记本服务器之前，我们将查看诊断页面。要访问 Dask 集群上的诊断页面，请打开网络浏览器并在地址栏中键入 `http://<your scheduler hostname>:8787`，将 <your scheduler hostname> 替换为您之前在两页前记录的公网 DNS 值。当页面加载时，点击顶部菜单中的“工作节点”。您应该看到一个类似于 图 11.48 的屏幕。

![c11_48.png](img/c11_48.png)

图 11.48 Dask 集群工作节点状态

您应该在表中看到六行。这些对应于集群中的每个工作节点。您可以看到每个工作节点的当前 CPU 使用率、内存使用率和网络活动。此页面有助于监控工作节点的整体健康状况。请保持此窗口打开，因为我们将在本章后面再次回到它。

最后，我们将连接到笔记本服务器。为此，按照您查找 dask-scheduler 容器公网 DNS 名称的步骤查找 dask-notebook 容器的公网 DNS 名称。一旦您复制了笔记本服务器的公网 DNS 名称，请打开网络浏览器并在地址栏中键入 `http://<your notebook hostname>:8888`，将 <your notebook hostname> 替换为您复制的公网 DNS 名称。您的屏幕应类似于 图 11.49。

![c11_49.png](img/c11_49.png)

图 11.49 Jupyter 登录界面

要查找登录令牌，请返回您的网络浏览器窗口，其中您已登录到 AWS 控制台，并转到 ECS 仪表板。导航到 dask-notebook 服务中当前运行的任务的任务详情，然后点击日志选项卡。您的屏幕应类似于 图 11.50。

![c11_50.png](img/c11_50.png)

图 11.50 任务日志界面

我们已将每个任务定义配置为将日志发送到 AWS CloudWatch，因此我们可以通过 ECS 仪表板访问任何运行容器的原始日志。如果您需要深入了解特定服务的幕后情况，请查看日志。默认情况下，Jupyter 启动时会将登录令牌打印到日志中。向下滚动，直到找到包含登录令牌的日志条目行。复制此值并将其粘贴到 Jupyter 登录窗口中，然后点击登录。您的屏幕应类似于 图 11.51。

![c11_51-R.png](img/c11_51-R.png)

图 11.51 Jupyter Lab 窗口

从这里开始，我们就可以在集群上运行代码了！在下一节中，我们将探讨如何将笔记本上传到笔记本服务器以及如何在集群上监控作业的执行。

## 11.2 在集群上运行和监控 Dask 作业

对于本节，我们将通过以下场景回到我们在第十章中探讨的情感分类器问题：

> 使用 Amazon Fine Foods 数据集，在 AWS 中的 Dask 集群上构建情感分类器模型，并监控作业的执行。

为了简洁起见，第十一章笔记本是第十章笔记本的简略摘录。它不是从原始数据到完整的情感分类器模型的完整流程，而是包含了上一节上传到 EFS 的数据中生成的 ZARR 文件。因此，第十一章笔记本只是构建分类器模型的一个简短示例，突出了在集群上运行代码所需的微小差异。在浏览完第十一章笔记本后，如果你愿意，你可以修改之前章节中的任何笔记本以在你的集群上运行。首先，将第十一章笔记本上传到你的 Jupyter Notebook 服务器。

在 Jupyter Notebook 服务器的首页上，点击文件资源管理器窗格中设置菜单下方向上的箭头图标。此按钮的位置在图 11.52 中显示。

![c11_52-R.png](img/c11_52-R.png)

图 11.52 将笔记本上传到 Jupyter Notebook 服务器

导航到第十一章笔记本的位置，然后点击上传。几秒钟后，你应该会在工作文件夹下方的文件资源管理器窗格中看到笔记本出现。双击笔记本以在新标签页中打开它。如前所述，这个笔记本中的代码与第十章完全相同。只有两个差异使得代码能够在集群上运行：使用分布式客户端接口，以及将 ZARR 文件存储的文件系统路径进行的小幅修改。

分布式客户端接口是使代码在集群上运行而不是在笔记本服务器上本地运行的关键。

列表 11.2 初始化分布式客户端

```
from dask.distributed import Client, progress
client = Client()
client 
```

在这个情况下，我们只需要简单地初始化客户端。在这段代码执行之后，任何计算类型的 Dask 方法（例如 `compute`、`head` 等）都将发送到集群而不是在本地执行。我们可以选择性地将调度器的 IP 地址和端口传递给客户端对象，但在这个情况下是不必要的。这是因为你在上一节中对笔记本服务器镜像所做的 Dockerfile 修改是添加了一个包含调度器 URI 的环境变量。如果没有在 `Client` 构造函数中显式传递调度器 URI，它将读取 `DASK_SCHEDULER_ADDRESS` 环境变量的值。执行此代码后，你应该会看到一个类似于 图 11.53 的结果。

![c11_53.eps](img/c11_53.png)

图 11.53 集群的客户端统计信息

这个信息显示，有六个工作节点在 Dask 集群中，正如我们预期的那样！现在我们可以运行任何 Dask 代码，并且它将在集群上执行。

对集群笔记本所做的第二个更改是在第二个单元格中。

列表 11.3 更改数据文件路径

```
from dask import array as da
feature_array = da.from_zarr('/data/sentiment_feature_array.zarr')
target_array = da.from_zarr('/data/sentiment_target_array.zarr') 
```

正如你所看到的，被引用的数据文件位于 /data 文件夹中。这是因为我们在上一节的任务定义中设置的挂载点将 EC2 实例中的 /efs 文件夹暴露给容器内的 /data 文件夹。这意味着你将任何数据复制到 EC2 实例上的 /efs 文件夹，这些数据将立即在笔记本服务器和其 /data 文件夹中的工作节点上可用。如果你想分析集群上的其他数据集，使用你之前在上一节中使用的步骤，通过 SCP 将 *arrays.tar* 文件上传到 EFS。

最后，在你执行笔记本中剩余的单元格之前，回到 Dask 诊断窗口，点击顶部菜单中的状态链接。状态页面提供了关于 Dask 作业执行的详细信息。一旦你看到该页面，就可以执行笔记本中剩余的单元格。这将启动在集群上构建情感分类器模型的过程，你将能够在诊断页面上看到该过程的详细信息。诊断页面的一个示例显示在 图 11.54 中。

![c11_54.eps](img/c11_54.png)

图 11.54 Dask 诊断页面的示例

状态页面的四个部分提供了关于作业在集群中进度的不同信息：

+   内存压力

+   工作节点级别的任务队列

+   任务流

+   进度

从左上角开始，在“存储的字节数”下面是内存压力信息。存储的字节数让我们知道整个集群中内存中保留的数据量。这个数字通常会随着数据处理上下波动。图表显示了每个工作者的内存压力。蓝色条表示工作者有足够的内存空间，而黄色条表示工作者可能快要用完内存，可能需要将数据溢出到磁盘。如果你有运行缓慢或随机崩溃的作业，请密切关注内存压力，以确保工作者不会用完内存。如果工作者持续承受大量内存压力，那么重新分区你的数据集并增加分区数量可能是个好主意。较小的数据块更容易放入内存，并降低需要溢出到磁盘的需求。

在内存压力图表下方是工作者级任务队列部分。这部分显示了根据调度器的当前执行计划，每个工作者当前排队等待执行的任务数量。蓝色条表示队列中可接受的任务数量，而红色条表示工作者正在等待工作。这通常发生在某个工作者依赖于其他工作者正在处理的一些数据时。通常，任务应该在工作者之间均匀分布。如果一个工作者的队列中任务数量远高于其他工作者，那么可能存在某个问题导致该工作者处理速度比其他工作者慢。检查并查看该工作者上是否运行了 Dask 之外的其他进程或是否存在其他性能问题是个好主意。

在工作者级任务队列部分右侧是作业进度部分。这部分显示了待处理任务的数量、已完成任务的数量以及是否发生错误。随着作业接近完成，进度条会逐渐填满。任何发生错误的任务将在另一个工作者上重试。

最后，在作业进度部分上方是任务流部分。这部分显示了每个工作者完成每个任务所需的时间。条形的颜色与进度条的颜色相对应。例如，如果一个`pandas_read`任务的进度条是绿色的，那么`pandas_read`任务的持续时间将在任务流中以绿色条显示。这可以用来发现慢作业中的低效之处。如果某种类型的操作耗时较长，可能可以通过重构代码使其更高效。它还可以用来帮助发现与工作者级任务队列类似的工作者的性能问题。例如，如果一个工作者通常需要 100 毫秒来完成一个`pandas_read`任务，而其他工作者每个任务只需要 50 毫秒，那么可能存在某个特定工作者的问题，导致其运行速度变慢。

另一种查看任务流的方法是查看底层的 DAG（有向无环图）。诊断仪表板实际上允许你在作业处理时实时查看底层的 DAG。要查看 DAG，请点击顶部菜单中的“图形”链接。图形页面的一个示例显示在图 11.55 中。

![c11_55.eps](img/c11_55.png)

图 11.55 实时 DAG 视图

此页上的 DAG 总是从左到右读取。绿色块表示当前正在处理的任务。灰色块表示等待上游依赖的任务，例如图右侧的块。红色块表示已完成任务的块，其结果正在内存中保留。下游任务的全部上游依赖项将在下游任务完成处理之前保留在内存中。在此之后，上游任务的数据将从内存中释放，块将变为蓝色。

## 11.3 清理 AWS 上的 Dask 集群

我们将要讨论的最后一件事是如何清理 AWS 中的服务。如本章前面所述，AWS 使用基于使用量的计费。这意味着，例如，每当一个 EC2 实例被置于运行状态时，AWS 就开始计时该 EC2 实例已运行的时间，并按分钟计费。AWS 免费层每月包括 750 小时的 EC2 使用量。在我们的集群配置中，有八个 EC2 实例运行，这意味着每个实例运行的小时数使用了八个小时。这意味着集群可以在线保持 93 小时，即不到四天，而不会产生费用。幸运的是，你可以通过本章前面配置的自动扩展组轻松地打开和关闭集群。

要关闭 EC2 实例，只需返回 AWS 控制台的 EC2 仪表板，在左侧菜单下的自动扩展部分点击“自动扩展组”。然后，选择 ECS 集群的自动扩展组（应该只有一个），点击编辑。在期望容量字段中，将 8 改为 0 并点击保存。你的屏幕应该看起来类似于图 11.56。

![c11_56.eps](img/c11_56.png)

图 11.56 关闭 EC2 自动扩展组

几分钟后，EC2 实例将开始关闭。你可以通过检查 EC2 实例管理器并观察现在运行的 EC2 实例现在处于关闭或终止状态来验证这一点。要稍后重新启动集群，你只需将期望容量从 0 改回 8（或你希望启动的实例数量）。

需要考虑的其他服务是 EFS 和 ECR。由于这两个都是存储服务，因此它们的计费基于所消耗的存储大小。只要你不将超过 5 GB 的总数据上传到/efs 文件夹，你就可以保持在 EFS 的免费层限制内。

不幸的是，ECR（Elastic Container Registry）的限制稍微严格一些。ECR 的免费层每月限制为 500 MB。按月存储意味着计算一个月内使用的存储平均量，如果这个平均值超过 500 MB，那么将产生可计费的使用费用。三个 Dask 集群映像的总空间大约为 2 GB，所以如果这些映像在 ECR 中保留超过大约一周，你将超出 ECR 免费层的限制。根据 ECR 的存储定价，每 GB/月 0.10 美元，存储这些映像整个月将花费 0.20 美元。如果你想避免所有可计费的费用，你必须在你完成练习后删除 ECR 仓库。你可以从 ECR 仓库管理器屏幕中这样做。然而，这不幸地意味着，如果你希望在以后的时间重新开始与集群一起工作，你必须重新部署映像并重新创建 ECS 服务。

一旦你关闭了 EC2 实例并删除了 ECR 仓库，所有基于使用的计费都将停止。

## 摘要

+   可以使用 Amazon AWS、Docker 和 ECS 在云中构建 Dask 集群，这让你可以根据工作负载的需求轻松调整集群的大小。

+   使用分布式任务调度器客户端将作业提交到 Dask 集群。分布式任务调度器将工作分割和组织到整个集群中，并将结果发送回最终用户。

+   分布式任务调度器有一个运行在端口 8787 的诊断页面，允许你监控作业的执行并识别集群的问题。

+   可以使用 EC2 自动扩展组快速启动和关闭集群，这让你能够控制资源成本，并在完成工作后轻松清理。
