# 第二部分

使用 Dask DataFrames 处理结构化数据

现在你已经对 Dask 如何使你既能处理大型数据集又能利用并行性有了基本的理解，你就可以通过实际数据集的动手实践来学习如何使用 Dask 解决常见的数据科学挑战。第二部分专注于 Dask DataFrames——这是广受欢迎的 Pandas DataFrame 的并行化实现——以及如何使用它们来清理、分析和可视化大型结构化数据集。

第三章通过解释 Dask 如何并行化 Pandas DataFrames，并描述为什么 Dask DataFrame API 的一些部分与其 Pandas 对应部分不同，来开启这一部分的内容。

第四章通过解决如何从各种数据源将数据读入 DataFrames 的问题，跳入了数据科学工作流程的第一部分。

第五章通过深入常见的数据操作和清理任务，如排序、过滤、重新编码和填充缺失数据，继续工作流程。

第六章展示了如何使用一些内置函数生成描述性统计，以及如何构建自己的自定义聚合和窗口函数。

第七章和第八章通过从基本可视化到高级交互式可视化，甚至是在地图上绘制基于位置的数据，结束第二部分的内容。

完成第二部分后，你将熟练掌握如何处理数据科学项目中常见的许多数据准备和分析任务，并且你将处于一个很好的位置，可以进入更高级的主题！

# 3

介绍 Dask DataFrames

**本章涵盖**

+   定义结构化数据并确定何时使用 Dask DataFrames

+   探索 Dask DataFrames 的组织方式

+   检查 DataFrames 以查看它们是如何分区的

+   处理 DataFrame 的一些局限性

在上一章中，我们开始探索 Dask 如何使用 DAGs 在多台机器上协调和管理复杂任务。然而，我们只看了使用延迟 API 的一些简单示例，以帮助说明 Dask 代码与 DAG 元素之间的关系。在本章中，我们将开始更仔细地查看 DataFrame API。我们还将遵循一个相当典型的数据科学工作流程来处理纽约市停车罚单数据。这个工作流程及其相应的章节可以在图 3.1 中看到。

![c03_01.eps](img/c03_01.png)

图 3.1 使用 Python 和 Dask 进行数据科学的流程

Dask DataFrame 围绕 Pandas DataFrame 包装延迟对象，以便您可以对更复杂的数据结构进行操作。而不是编写自己的复杂函数网络，DataFrame API 包含一系列复杂的转换方法，如笛卡尔积、连接、分组操作等，这些方法对于常见的数据处理任务非常有用。在我们深入探讨这些操作之前，我们将在第五章中这样做，我们将从解决数据收集的必要背景知识开始探索 Dask。更具体地说，我们将研究 Dask DataFrame 如何非常适合操作*结构化数据*，即由行和列组成的数据。我们还将研究 Dask 如何通过将数据分成称为*分区*的小块来支持并行处理和处理大型数据集。此外，我们将在本章中探讨一些性能优化的最佳实践。

## 3.1 为什么使用 DataFrame？

在自然界中找到的数据形状通常以两种方式之一来描述：结构化或非结构化。结构化数据由行和列组成：从简单的电子表格到复杂的数据库系统，结构化数据是存储信息的直观方式。图 3.2 展示了一个具有行和列的结构化数据集示例。

![c03_02.eps](img/c03_02.png)

图 3.2 结构化数据示例

当思考数据时，自然倾向于这种格式，因为这种结构有助于将相关的信息片段保持在同一视觉空间中。一行代表一个逻辑实体：在电子表格中，每一行代表一个人。行由一个或多个列组成，这些列代表我们对每个实体的了解。在电子表格中，我们记录了每个人的姓氏、名字、出生日期和唯一标识符。许多类型的数据都可以适应这种形状：来自销售点的交易数据、市场调查结果、点击流数据，甚至经过特殊编码后的图像数据。

由于结构化数据的组织方式，我们很容易想到许多不同的数据操作方法。例如，我们可以找到数据集中最早的出生日期，过滤掉不符合特定模式的人，按姓氏将人分组，或按名字对人进行排序。将此与如果我们将其存储在几个列表对象中的数据可能看起来如何进行比较。

列表 3.1 图 3.2 的列表表示

```
person_IDs = [1,2,3]
person_last_names = ['Smith', 'Williams', 'Williams']
person_first_names = ['John', 'Bill', 'Jane']
person_DOBs = ['1982-10-06', '1990-07-04', '1989-05-06'] 
```

在 列表 3.1 中，列被存储为单独的列表。尽管仍然可以执行之前建议的所有转换，但并不立即明显这四个列表是相互关联的，并形成一个完整的数据集。此外，对数据进行分组和排序等操作所需的代码将相当复杂，并且需要深入了解数据结构和算法来编写高效执行的代码。Python 提供了许多不同的数据结构，我们可以使用它们来表示这些数据，但没有一个像 DataFrame 那样直观地用于存储结构化数据。

类似于电子表格或数据库表，DataFrame 是按行和列组织的。然而，当与 DataFrame 一起工作时，我们需要注意一些额外的术语：索引和轴。图 3.3 展示了 DataFrame 的结构。

![c03_03.eps](img/c03_03.png)

图 3.3 从 图 3.2 的结构化数据示例的 Dask 表示

图 3.3 中的示例显示了从 图 3.2 的结构化数据到 DataFrame 的表示。注意图中的附加标签：行被称为“轴 0”，列被称为“轴 1”。当处理会改变数据形状的 DataFrame 操作时，这一点很重要。DataFrame 操作默认在轴 0 上工作，所以除非您明确指定，否则 Dask 将按行执行操作。

图 3.3 中突出显示的另一个区域是索引。索引为每一行提供了一个标识符。理想情况下，这些标识符应该是唯一的，特别是如果您计划将索引用作与其他 DataFrame 连接的键。然而，Dask 并不强制唯一性，因此如果需要，您可以有重复的索引。默认情况下，DataFrame 是以类似于 图 3.3 中看到的顺序整数索引创建的。如果您想指定自己的索引，可以将 DataFrame 中的某一列设置为索引，或者您可以创建自己的索引对象并将其分配给 DataFrame 的索引。我们将在第五章中深入探讨常见的索引函数，但 Dask 中索引的重要性不容忽视：它们是跨机器集群分配 DataFrame 工作负载的关键。考虑到这一点，我们现在将探讨如何使用索引来形成分区。

## 3.2 Dask 和 Pandas

如前几次提到的，Pandas 是一个非常流行且强大的用于分析结构化数据的框架，但它的最大局限性在于它没有考虑到可扩展性。Pandas 非常适合处理小型结构化数据集，并且高度优化以在内存中存储的数据上执行快速和高效的操作。然而，正如我们在第一章的假设厨房场景中看到的，随着工作量的显著增加，聘请额外的人手并将任务分散到多个工作者上可能是一个更好的选择。这就是 Dask 的 DataFrame API 发挥作用的地方：通过围绕 Pandas 提供智能包装，将大型数据帧分割成更小的部分，并将它们分散到一组工作者中，可以更快、更稳健地完成大型数据集的操作。

Dask 管理的 DataFrame 的不同部分被称为*分区*。每个分区都是一个相对较小的 DataFrame，可以被分配给任何工作者，并在必要时保持其完整的血缘关系以供重新生成。图 3.4 展示了 Dask 如何使用分区进行并行处理。

在图 3.4 中，你可以看到 Pandas 和 Dask 处理数据集的方式有何不同。使用 Pandas，数据集将被加载到内存中，并逐行顺序处理。另一方面，Dask 可以将数据分割成多个分区，允许工作负载被*并行化*。这意味着如果我们有一个要应用于 DataFrame 的长时间运行函数，Dask 可以通过在多台机器上分散工作来更有效地完成工作。然而，需要注意的是，图 3.4 中的 DataFrame 仅用于示例。如前所述，任务调度器确实会在过程中引入一些开销，因此使用 Dask 处理只有 10 行数据的 DataFrame 可能不是最快的解决方案。图 3.5 展示了两个主机如何更详细地协调在这个分割数据集上的工作。

由于节点 1 正在驱动计算并告诉节点 2 做什么，它目前承担着任务调度器的角色。节点 1 告诉节点 2 处理分区 2，而节点 1 处理分区 1。每个节点完成其处理任务，并将其部分结果发送回客户端。然后客户端组装结果的部分，并显示输出。

![c03_04.eps](img/c03_04.png)

图 3.4 Dask 允许多个主机并行处理单个 Pandas DataFrame。

### 3.2.1 管理 DataFrame 分区

由于分区可能会对性能产生如此重大的影响，你可能会担心管理分区将是构建 Dask 工作负载中困难且繁琐的部分。然而，无需担忧：Dask 尝试通过包含一些合理的默认值和启发式方法来创建和管理分区，以帮助你在不进行手动调优的情况下获得尽可能多的性能。例如，当使用 Dask DataFrames 的 `read_csv` 方法读取数据时，默认分区大小为每个 64 MB（这也称为默认块大小）。考虑到现代服务器通常有数十吉字节 RAM，64 MB 可能看起来相当小，但这是一种足够小的数据量，如果需要，它可以快速通过网络传输，但足够大，以最小化机器在等待下一个分区到来时耗尽可执行任务的可能性。使用默认的或用户指定的块大小，数据将被分割成必要的分区数量，以确保每个分区的大小不超过块大小。如果你希望创建具有特定分区数的 DataFrame，你可以在创建 DataFrame 时通过传递 `npartitions` 参数来指定这一点。

![c03_05.eps](img/c03_05.png)

图 3.5 在多台机器上并行处理数据

列表 3.2 使用特定分区数创建 DataFrame

```
import pandas
import dask.dataframe as daskDataFrame

person_IDs = [1,2,3,4,5,6,7,8,9,10]
person_last_names = ['Smith', 'Williams', 'Williams','Jackson','Johnson','Smith','Anderson','Christiansen','Carter','Davidson']
person_first_names = ['John', 'Bill', 'Jane','Cathy','Stuart','James','Felicity','Liam','Nancy','Christina']
person_DOBs = ['1982-10-06', '1990-07-04', '1989-05-06', '1974-01-24', '1995-06-05', '1984-04-16', '1976-09-15', '1992-10-02', '1986-02-05', '1993-08-11']    ①  

peoplePandasDataFrame = pandas.DataFrame({'Person ID':personIDs, 
              'Last Name': personLastNames, 
              'First Name': personFirstName,
             'Date of Birth': personDOBs},
 columns=['Person ID', 'Last Name', 'First Name', 'Date of Birth'])    ②  
 peopleDaskDataFrame = daskDataFrame.from_pandas(peoplePandasDataFrame, npartitions=2)    ③   
```

在 列表 3.2 中，我们创建了一个 Dask DataFrame，并使用 `npartitions` 参数显式地将它分割成两个分区。通常，Dask 会将这个数据集放入一个分区中，因为它相当小。

列表 3.3 检查 Dask DataFrame 的分区

```
print(people_dask_df.divisions)    ①  
print(people_dask_df.npartitions)    ②   
```

列表 3.3 展示了 Dask DataFrames 的几个有用属性，这些属性可以用来检查 DataFrame 的分区情况。第一个属性，`divisions`（0, 5, 9），显示了分区方案的边界（记住分区是在索引上创建的）。这可能会看起来有些奇怪，因为有两个分区但三个边界。每个分区的边界由来自 `divisions` 列表的一对数字组成。第一个分区的边界是“从 0 到（但不包括）5”，这意味着它将包含行 0、1、2、3 和 4。第二个分区的边界是“从 5 通过（包括）9”，这意味着它将包含行 5、6、7、8 和 9。最后一个分区始终包括上边界，而其他分区则达到但不包括它们的上边界。

第二个属性，`npartitions`，简单地返回 DataFrame 中存在的分区数。

列表 3.4 检查 DataFrame 中的行

```
people_dask_df.map_partitions(len).compute()    ①  

''' Produces the output: 
 0    5
 1    5
 dtype: int64 ''' 
```

列表 3.4 展示了如何使用 `map_partitions` 方法来计算每个分区的行数。`map_partitions` 通常将给定的函数应用于每个分区。这意味着 `map_partitions` 调用的结果将返回一个与 DataFrame 当前分区数量相等的 Series。由于在这个 DataFrame 中我们有两个分区，所以调用结果返回了两个项目。输出显示每个分区包含五行，这意味着 Dask 将 DataFrame 分割成了两个相等的部分。

有时候可能需要更改 Dask DataFrame 中的分区数量。尤其是在你的计算包括大量过滤操作时，每个分区的尺寸可能会变得不平衡，这可能会对后续计算的性能产生负面影响。原因在于，如果一个分区突然包含了大部分数据，所有并行化的优势实际上都丧失了。让我们来看一个这样的例子。首先，我们将通过在我们的原始 DataFrame 上应用一个过滤器来创建一个新的 DataFrame，该过滤器移除了所有姓威廉姆斯的人。然后，我们将使用相同的 `map_partitions` 调用来计算每个分区的行数，以检查新 DataFrame 的构成。

列表 3.5 DataFrame 重新分区

```
people_filtered = people_dask_df[people_dask_df['Last Name'] != 'Williams']
print(people_filtered.map_partitions(len).compute())    ①  

people_filtered_reduced = people_filtered.repartition(npartitions=1)
print(people_filtered_reduced.map_partitions(len).compute())    ②   
```

注意发生了什么：第一个分区现在只包含三行，第二个分区有原来的五行。姓威廉姆斯的人恰好在前一个分区中，所以我们的新 DataFrame 变得相当不平衡。

列表中的第二行和第三行代码旨在通过在过滤后的 DataFrame 上使用 `repartition` 方法来修复不平衡。这里的 `npartitions` 参数与我们在创建初始 DataFrame 时使用的 `npartitions` 参数的作用相同。只需指定你想要的分区数量，Dask 就会确定需要做什么来实现这一点。如果你指定了一个比当前分区数量低的数字，Dask 将通过连接现有分区来合并它们。如果你指定了一个比当前分区数量高的数字，Dask 将将现有分区分割成更小的部分。你可以在程序的任何时间点调用 `repartition` 来启动这个过程。然而，像所有其他 Dask 操作一样，它是一个惰性计算。实际上，直到你调用 `compute`、`head` 等操作之前，数据实际上是不会移动的。再次在新的 DataFrame 上调用 `map_partitions` 函数，我们可以看到分区数量已减少到一，并且它包含了所有八行。请注意，如果你再次重新分区，这次增加分区数量，旧的分隔（0、5、9）将被保留。如果你想均匀分割分区，你需要手动更新分隔以匹配你的数据。

### 3.2.2 什么是洗牌？

既然我们已经了解到分区的重要性，探讨了 Dask 如何处理分区，以及学习了如何影响它，我们将通过了解分布式计算中经常遇到的挑战来结束这次讨论：处理 *洗牌*。不，我并不是在谈论舞蹈动作——坦白说，我并不是提供舞蹈建议的最佳人选！在分布式计算中，洗牌是将所有分区广播到所有工作者的过程。当执行排序、分组和索引操作时，洗牌数据是必要的，因为每一行都需要与整个 DataFrame 中的每一行进行比较，以确定其正确的相对位置。这是一个耗时的操作，因为它需要在网络上传输大量数据。让我们看看这可能会是什么样子。

![c03_06.eps](img/c03_06.png)

图 3.6 需要洗牌的 `GroupBy` 操作

在 图 3.6 中，我们看到如果我们想按姓氏对数据进行分组会发生什么。例如，我们可能想找到按姓氏最年长的人。对于大多数数据，这没有问题。这个数据集中大多数姓氏都是唯一的。正如你在 图 3.6 中的数据中可以看到，只有两种情况有多个同姓的人：威廉姆斯和史密斯。对于两个名叫威廉姆斯的人，他们处于同一个分区，所以服务器 1 可以在本地获取所有必要的信息来确定最老的威廉姆斯出生于 1989 年。然而，对于史密斯这个名字，有一个史密斯在分区 1，另一个在分区 2。在这两种情况下，为了使 Dask 能够比较每个史密斯的出生日期，其中一个人必须通过网络传输。

根据需要处理的数据，完全避免洗牌操作可能不可行。然而，你可以做一些事情来最小化洗牌数据的需求。首先，确保数据以预排序的顺序存储将消除使用 Dask 对数据进行排序的需求。如果可能的话，在源系统（如关系数据库）中对数据进行排序可能比在分布式系统中排序更快、更高效。其次，使用排序列作为 DataFrame 的索引将提高连接操作的效率。当数据预排序时，查找操作非常快，因为可以使用 DataFrame 上定义的分区来确定某个特定行所在的分区。最后，如果你必须使用触发洗牌的操作，如果你有资源，请持久化结果。这将防止在 DataFrame 需要重新计算时再次洗牌数据。

## 3.3 Dask DataFrames 的局限性

现在你已经对 DataFrame API 的用途有了很好的了解，通过介绍 DataFrame API 的一些局限性来结束本章将是有帮助的。

首先且最重要的是，Dask DataFrame 并不暴露整个 Pandas API。尽管 Dask DataFrame 由较小的 Pandas DataFrame 组成，但 Pandas 在某些方面做得很好的函数并不适合分布式环境。例如，会改变 DataFrame 结构的函数，如插入和弹出，由于 Dask DataFrame 是不可变的，因此不支持这些函数。一些更复杂的窗口操作也不支持，例如扩展和 EWM 方法，以及像堆叠/取消堆叠和熔合这样的复杂转置方法，因为它们倾向于导致大量数据洗牌。通常，这些昂贵的操作并不需要在完整的原始数据集上真正执行。在这些情况下，你应该使用 Dask 来完成所有正常的数据准备、过滤和转换，然后将最终数据集导入 Pandas。这样，你就可以在减少的数据集上执行这些昂贵的操作。Dask 的 DataFrame API 使得与 Pandas DataFrame 交互变得非常容易，因此当使用 Dask DataFrame 分析数据时，这种模式非常有用。

第二个局限性是与关系型操作相关，例如 `join`/`merge`、`groupby` 和 `rolling`。尽管这些操作是支持的，但它们很可能会涉及大量洗牌，从而成为性能瓶颈。这可以通过使用 Dask 准备一个较小的数据集并将其导入 Pandas 来最小化，或者通过限制这些操作仅使用索引来使用。例如，如果我们想将一个人的 DataFrame 与交易的 DataFrame 进行连接，如果这两个数据集都按 Person ID 排序并索引，那么这个计算将显著更快。这将最小化每个记录分散在许多分区中的可能性，从而使得洗牌更加高效。

第三，由于 Dask 的分布式特性，索引有一些挑战。如果你希望将 DataFrame 中的某一列用作索引而不是默认的数字索引，则需要对其进行排序。如果数据是预先排序的，这根本不是问题。如果数据没有预先排序，则对整个 DataFrame 进行排序可能非常缓慢，因为它需要大量洗牌。实际上，每个分区首先需要排序，然后需要与其他每个分区合并并再次排序。有时可能需要这样做，但如果你能主动将你的数据预先排序以供所需的计算，这将为你节省大量时间。

你可能注意到的另一个与索引相关的显著差异是 Dask 处理 `reset_index` 方法的方式。与 Pandas 不同，在 Pandas 中这将重新计算整个 DataFrame 的新顺序索引，而 Dask DataFrame 中的该方法表现得像是一个 `map_partitions` 调用。这意味着每个分区将获得自己的从 0 开始的顺序索引，因此整个 DataFrame 将不再具有唯一的顺序索引。在 图 3.7 中，你可以看到这种效果。

![c03_07.eps](img/c03_07.png)

图 3.7 调用 `reset_index` 在 Dask DataFrame 上的结果

每个分区包含五行，因此当我们调用 `reset_index` 时，前五行的索引保持不变，但下一五行（位于下一个分区中）从 0 开始。不幸的是，没有简单的方法可以在分区感知方式下重置索引。因此，请谨慎使用 `reset_index` 方法，并且仅在你不打算使用生成的顺序索引进行连接、分组或排序 DataFrame 时使用。

最后，由于 Dask DataFrame 由多个 Pandas DataFrame 组成，因此在 Pandas 中效率低下的操作在 Dask 中也会效率低下。例如，使用 `apply` 和 `iterrows` 方法按行迭代在 Pandas 中是出了名的低效。因此，遵循 Pandas 的最佳实践将在使用 Dask DataFrame 时提供最佳性能。如果你还没有很好地掌握 Pandas，继续磨练你的技能不仅会在你更熟悉 Dask 和分布式工作负载时对你有所帮助，而且对作为数据科学家的一般工作也会有所帮助！

## 摘要

+   Dask DataFrame 由行（轴 0）、列（轴 1）和索引组成。

+   DataFrame 方法默认情况下倾向于按行操作。

+   通过访问 DataFrame 的 `divisions` 属性可以检查 DataFrame 的分区情况。

+   过滤 DataFrame 可能会导致每个分区的尺寸不平衡。为了获得最佳性能，分区的大小应该大致相等。在过滤大量数据后，使用 `repartition` 方法重新分区 DataFrame 是一个好习惯。

+   为了获得最佳性能，DataFrame 应该通过逻辑列进行索引，通过其索引进行分区，并且索引应该是预排序的。

# 4

将数据加载到 DataFrame 中

**本章涵盖**

+   从分隔符文本文件创建 DataFrame 并定义数据模式

+   从 SQL 关系型数据库中提取数据并使用 Dask 进行操作

+   从分布式文件系统（S3 和 HDFS）中读取数据

+   处理存储在 Parquet 格式的数据

在前三章中，我已经给你介绍了很多概念——所有这些都将在你成为 Dask 专家的旅程中为你提供帮助。但是，我们现在准备卷起袖子开始处理一些数据。作为提醒，图 4.1 展示了我们在处理 Dask 功能时将遵循的数据科学工作流程。

![c04_01.eps](img/c04_01.png)

图 4.1 使用 Python 和 Dask 进行数据科学的工作流程

在本章中，我们停留在工作流程的最初步骤：问题定义和数据收集。在接下来的几章中，我们将使用纽约市停车罚单数据来回答以下问题：

我们能在数据中找到哪些与纽约市停车管理部门发放的罚单数量增加或减少相关的模式？

或许我们会发现老旧车辆更容易收到罚单，或者可能是某种特定颜色比其他颜色更容易吸引停车管理部门的注意。使用这个指导问题，我们将使用 Dask DataFrames 收集、清理和探索相关数据。考虑到这一点，我们将首先学习如何将数据读入 Dask DataFrames。

数据科学家面临的一个独特挑战是我们倾向于研究“静止的数据”，或者那些并非专门为预测建模和分析目的而收集的数据。这与传统学术研究中精心且深思熟虑地收集数据的方式大相径庭。因此，你可能会在整个职业生涯中遇到各种存储介质和数据格式。在本章中，我们将介绍如何读取一些最流行的格式和存储系统中的数据，但绝不意味着本章涵盖了 Dask 能力的全部范围。Dask 在许多方面都非常灵活，DataFrame API 与大量数据收集和存储系统的接口能力就是其光辉例证。

当我们处理将数据读入 DataFrames 的过程时，要牢记之前章节中关于 Dask 组件的知识：我们将创建的 Dask DataFrames 由许多逻辑上划分成分区的 Pandas DataFrames 组成。在 Dask DataFrame 上执行的所有操作都会生成一个 DAG（有向无环图）的 Delayed 对象，这些对象可以被分发到多个进程或物理机器上。任务调度器控制任务图的分发和执行。现在，让我们转向数据！

## 4.1 从文本文件中读取数据

我们将从最简单、最常见的数据格式开始：定界文本文件。定界文本文件有多种风味，但所有文件都共享使用称为*定界符*的特殊字符来将数据划分为逻辑行和列的通用概念。

每种分隔文本文件格式都有两种类型的分隔符：行分隔符和列分隔符。行分隔符是一个特殊字符，表示你已到达行的末尾，其右侧的任何额外数据都应被视为下一行的一部分。最常见的行分隔符只是一个换行符（`\n`）或一个回车符后跟一个换行符（`\r\n`）。按行分隔是一种标准选择，因为它提供了额外的视觉上分割原始数据的好处，并反映了电子表格的布局。

同样，列分隔符表示列的结束，其右侧的任何数据都应被视为下一列的一部分。在所有流行的列分隔符中，逗号（`,`）是最常用的。实际上，使用逗号作为列分隔符的分隔文本文件有一个特殊的文件格式，名为*逗号分隔值*或简称为 CSV。其他常见选项包括管道（`|`）、制表符、空格和分号。

在图 4.2 中，你可以看到分隔文本文件的一般结构。这个特定的文件是一个 CSV 文件，因为我们使用逗号作为列分隔符。此外，由于我们使用换行符作为行分隔符，你可以看到每一行都在自己的行上。

![c04_02.eps](img/c04_02.png)

图 4.2 分隔文本文件的结构

文件分隔文本的另外两个尚未讨论的属性包括可选的标题行和文本限定符。标题行简单来说就是使用第一行来指定列名。在这里，人员 ID、姓氏和名字并不是对一个人的描述；它们是**元数据**，用于描述数据结构。虽然不是必需的，但标题行对于传达数据结构应该包含的内容是有帮助的。

*文本限定符是另一种特殊字符，用于表示列的内容是文本字符串。在允许实际数据包含用作行或列分隔符的字符的情况下，它们非常有用。这在处理包含文本数据的 CSV 文件时是一个相当常见的问题，因为逗号通常出现在文本中。用文本限定符包围这些列表示，在文本限定符内部出现的任何列或行分隔符实例都应该被忽略。

现在你已经了解了分隔文本文件的结构，让我们看看如何通过将一些分隔文本文件导入 Dask 来应用这些知识。在第二章中我们简要查看的纽约市停车罚单数据是以一组 CSV 文件的形式提供的，因此这将是一个非常适合本例的数据集。如果你还没有下载数据，你可以通过访问 www.kaggle.com/new-york-city/nyc-parking-tickets 来下载。正如我之前提到的，为了方便起见，我已经将数据解压到了我正在使用的 Jupyter 笔记本所在的同一个文件夹中。如果你将数据放在了其他地方，你需要更改文件路径以匹配你保存数据的位置。

列表 4.1 使用 Dask 默认设置导入 CSV 文件

```
import dask.dataframe as dd
from dask.diagnostics import ProgressBar

fy14 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2014__August_2013___June_2014_.csv')
fy15 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2015.csv')
fy16 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2016.csv')
fy17 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2017.csv')

fy17 
```

在 列表 4.1 中，前三行应该看起来很熟悉：我们只是导入了 DataFrame 库和 ProgressBar 上下文。在接下来的四行代码中，我们正在读取 NYC 停车罚单数据集附带的所有四个 CSV 文件。目前，我们将每个文件读取到它自己的单独 DataFrame 中。让我们通过检查 `fy17` DataFrame 来看看发生了什么。

![c04_03.eps](img/c04_03.png)

图 4.3 `fy17` DataFrame 的元数据

在 图 4.3 中，我们看到了 `fy17` DataFrame 的元数据。使用默认的 64 MB 块大小，数据被分割成了 33 个分区。你可能还记得这一点来自第三章。你还可以看到顶部的列名，但它们是从哪里来的？默认情况下，Dask 假设你的 CSV 文件将有一个标题行，而我们的文件确实有一个标题行。如果你用你最喜欢的文本编辑器查看原始 CSV 文件，你将看到文件的第一行上的列名。如果你想查看所有列名，你可以检查 DataFrame 的 `columns` 属性。

列表 4.2 检查 DataFrame 的列

```
fy17.columns

'''
Produces the output:

Index([u'Summons Number', u'Plate ID', u'Registration State', u'Plate Type', u'Issue Date', u'Violation Code', u'Vehicle Body Type', u'Vehicle Make', u'Issuing Agency', u'Street Code1', u'Street Code2', u'Street Code3',u'Vehicle Expiration Date', u'Violation Location',
       u'Violation Precinct', u'Issuer Precinct', u'Issuer Code',
       u'Issuer Command', u'Issuer Squad', u'Violation Time',
       u'Time First Observed', u'Violation County',
       u'Violation In Front Of Or Opposite', u'House Number', u'Street Name', u'Intersecting Street', u'Date First Observed', u'Law Section',
       u'Sub Division', u'Violation Legal Code', u'Days Parking In Effect    ', u'From Hours In Effect', u'To Hours In Effect', u'Vehicle Color',
       u'Unregistered Vehicle?', u'Vehicle Year', u'Meter Number',
       u'Feet From Curb', u'Violation Post Code', u'Violation Description',
       u'No Standing or Stopping Violation', u'Hydrant Violation',
       u'Double Parking Violation'],
      dtype='object')
''' 
```

如果你偶然查看其他 DataFrame 的列，比如 `fy14（2014 年停车罚单）`，你会注意到列与 `fy17（2017 年停车罚单）` DataFrame 的列不同。看起来纽约市政府在 2017 年改变了它收集关于停车违规的数据。例如，违规的纬度和经度在 2017 年之前没有记录，因此这些列对于分析年度趋势（例如停车违规“热点”如何在整个城市中迁移）将没有用。如果我们简单地像这样连接数据集，我们会得到一个包含大量缺失值的 DataFrame。在我们合并数据集之前，我们应该找到所有四个 DataFrame 共有的列。然后我们应该能够简单地联合 DataFrame 来生成一个新的 DataFrame，其中包含所有四年的数据。

我们可以手动查看每个 DataFrame 的列并推断哪些列重叠，但这将非常低效。相反，我们将通过利用 DataFrame 的 `columns` 属性和 Python 的集合操作来自动化这个过程。以下列表显示了如何进行此操作。

列表 4.3 查找四个 DataFrame 之间的公共列

```
# Import for Python 3.x
from functools import reduce

columns = [set(fy14.columns),
    set(fy15.columns),
    set(fy16.columns),
    set(fy17.columns)]
common_columns = list(reduce(lambda a, i: a.intersection(i), columns)) 
```

在第一行，我们创建了一个包含四个集合对象的列表，分别代表每个 DataFrame 的列。在下一行，我们利用集合对象的 `intersection` 方法，该方法返回一个包含两个集合中存在的项的集合。通过将其包装在 `reduce` 函数中，我们能够遍历每个 DataFrame 的元数据，提取所有四个 DataFrame 共同的列，并丢弃在所有四个 DataFrame 中未找到的列。我们最终得到以下简化的列列表：

```
['House Number',
 'No Standing or Stopping Violation',
 'Sub Division',
 'Violation County',
 'Hydrant Violation',
 'Plate ID',
 'Plate Type',
 'Vehicle Year',
 'Street Name',
 'Vehicle Make',
'Issuing Agency',
...
 'Issue Date'] 
```

现在我们有一组所有四个 DataFrame 共享的公共列，让我们看一下 `fy17` DataFrame 的前几行。

列表 4.4 查看 `fy17` DataFrame 的头部

```
fy17[common_columns].head() 
```

![c04_04.eps](img/c04_04.png)

图 4.4 使用公共列集查看 `fy17` DataFrame 的前五行

在 列表 4.4 中发生了两件重要的事情：列过滤操作和顶部收集操作。在 DataFrame 名称右侧的方括号中指定一个或多个列是您在 DataFrame 中选择/过滤列的主要方式。由于 `common_columns` 是一个列名列表，我们可以将其传递给列选择器，以获取包含列表中列的结果。我们还链式调用了 `head` 方法，这允许您查看 DataFrame 的顶部 *n* 行。如图 图 4.4 所示，默认情况下，它将返回 DataFrame 的前五行，但您可以将要检索的行数作为参数指定。例如，`fy17.head(10)` 将返回 DataFrame 的前 10 行。请注意，当您从 Dask 获取行时，它们正在被加载到您的计算机 RAM 中。因此，如果您尝试返回过多的数据行，您将收到内存不足错误。现在让我们在 `fy14` DataFrame 上尝试相同的调用。

列表 4.5 查看 `fy14` DataFrame 的头部

```
fy14[common_columns].head()

'''
Produces the following output:

Mismatched dtypes found in `pd.read_csv`/`pd.read_table`.

+-----------------------+---------+----------+
| Column                | Found   | Expected |
+-----------------------+---------+----------+
| Issuer Squad          | object  | int64    |
| Unregistered Vehicle? | float64 | int64    |
| Violation Description | object  | float64  |
| Violation Legal Code  | object  | float64  |
| Violation Post Code   | object  | float64  |
+-----------------------+---------+----------+

The following columns also raised exceptions on conversion:

- Issuer Squad
  ValueError('cannot convert float NaN to integer',)
- Violation Description
  ValueError('invalid literal for float(): 42-Exp. Muni-Mtr (Com. Mtr. Z)',)
- Violation Legal Code
  ValueError('could not convert string to float: T',)
- Violation Post Code
  ValueError('invalid literal for float(): 05 -',)

Usually this is due to dask's dtype inference failing, and
*may* be fixed by specifying dtypes manually
''' 
```

看起来 Dask 在尝试读取 `fy14` 数据时遇到了麻烦！幸运的是，Dask 开发团队在这个错误消息中给了我们一些相当详细的信息，关于发生了什么。五个列——发行方小队、未注册车辆？、违规描述、违规法律代码和违规邮政代码——未能正确读取，因为它们的数据类型不是 Dask 预期的。正如我们在第二章中学到的，Dask 使用随机抽样来推断数据类型，以避免扫描整个（可能巨大的）DataFrame。尽管这通常效果很好，但当列中缺少大量值或绝大多数数据可以归类为一种数据类型（如整数）时，它可能会失败，但少数边缘情况会打破这个假设（如一个或两个随机字符串）。当这种情况发生时，Dask 会在开始处理计算时抛出异常。为了帮助 Dask 正确读取我们的数据集，我们需要手动为我们的数据定义一个模式，而不是依赖于类型推断。在我们着手做那之前，让我们回顾一下 Dask 中可用的数据类型，这样我们就可以为我们的数据创建一个适当的模式。

### 4.1.1 使用 Dask 数据类型

与关系型数据库系统类似，列数据类型在 Dask DataFrame 中起着重要作用。它们控制可以在列上执行的操作类型，过载运算符（+、- 等）的行为，以及如何分配内存来存储和访问列的值。与 Python 中的大多数集合和对象不同，Dask DataFrame 使用显式类型而不是鸭子类型。这意味着列中包含的所有值都必须符合相同的类型。正如我们之前所看到的，如果发现列中的值违反了列的数据类型，Dask 将会抛出错误。

由于 Dask DataFrame 由 Pandas DataFrame 组成的分区构成，而 Pandas DataFrame 又是由 NumPy 数组组成的复杂集合，因此 Dask 从 NumPy 中获取其数据类型。NumPy 库是 Python 中一个强大且重要的数学库。它使用户能够执行线性代数、微积分和三角学的先进操作。这个库对于数据科学的需求非常重要，因为它为 Python 中许多统计分析方法和机器学习算法提供了基石数学。让我们看看 NumPy 的数据类型，这些类型可以在图 4.5 中看到。

![c04_05.eps](img/c04_05.png)

图 4.5 Dask 使用的 NumPy 数据类型

如您所见，许多这些类型反映了 Python 中的原始类型。最大的区别是 NumPy 数据类型可以显式地使用指定的位宽来定义。例如，`int32`数据类型是一个 32 位整数，允许任何介于-2,147,483,648 和 2,147,483,647 之间的整数。相比之下，Python 总是根据您的操作系统和硬件支持使用最大位宽。因此，如果您在 64 位 CPU 上运行 64 位操作系统，Python 将始终分配 64 位内存来存储一个整数。在适当的情况下使用较小的数据类型的好处是您可以在一次内存和 CPU 缓存中保存更多的数据，从而实现更快、更高效的计算。这意味着在创建数据模式时，您应该始终选择可以存储数据的可能最小的数据类型。然而，风险是如果某个值超过了特定数据类型允许的最大大小，您将遇到溢出错误，因此您应该仔细考虑数据的范围和域。

例如，考虑美国的房价：房价通常高于$32,767，如果历史通货膨胀率持续存在，在相当长的一段时间内不太可能超过$2,147,483,647。因此，如果您要将房价四舍五入到最接近的整数，`int32`数据类型将是最合适的。虽然`int64`和`int128`类型足够宽，可以容纳这个数字范围，但使用超过 32 位的内存来存储每个值将是不高效的。同样，使用`int8`或`int16`将不足以容纳数据，从而导致溢出错误。

如果没有适合您数据的 NumPy 数据类型，可以将列存储为`object`类型，这代表任何 Python 对象。这也是当 Dask 的类型推断遇到包含数字和字符串混合的列，或者无法确定使用适当的数据类型时，Dask 默认使用的数据类型。然而，这个规则的一个常见例外是当您有一个具有高比例缺失数据的列。请看图 4.6，它再次显示了最后一个错误消息的部分输出。

![c04_06.eps](img/c04_06.png)

图 4.6 一个显示不匹配数据类型的 Dask 错误

你真的相信一个名为“违规描述”的列应该是浮点数吗？可能不会！通常，我们可以预期描述列是文本类型，因此 Dask 应该使用对象数据类型。那么为什么 Dask 的类型推断认为该列包含 64 位浮点数呢？实际上，这个 DataFrame 中的大多数记录都有缺失的违规描述。在原始数据中，它们只是空白。Dask 在解析文件时将空白记录视为空值，并默认使用 NumPy 的 NaN（不是一个数字）对象 `np.nan` 来填充缺失值。如果你使用 Python 内置的类型函数来检查对象的类型，它会报告 `np.nan` 是浮点类型。因此，由于 Dask 的类型推断在尝试推断“违规描述”列的类型时随机选择了一组 `np.nan` 对象，它假设该列必须包含浮点数。现在让我们修复这个问题，以便我们可以使用适当的数据类型读取我们的 DataFrame。

### 4.1.2 为 Dask DataFrame 创建模式

在处理数据集时，通常你会在事先知道每列的数据类型、它是否可以包含缺失值以及其有效值范围。这些信息统称为数据的“模式”。如果你从关系型数据库中获取数据集，你很可能知道该数据集的模式。数据库表中的每一列都必须有一个已知的良好数据类型。如果你提前有这些信息，使用 Dask 就像编写模式并将其应用于 `read_csv` 方法一样简单。你将在本节的末尾看到如何做到这一点。然而，有时你可能不知道模式是什么，你需要自己找出它。也许你正在从没有适当文档的 Web API 中提取数据，或者你正在分析数据提取，并且没有访问数据源。这两种方法都不是理想的，因为它们可能会很繁琐且耗时，但有时你可能真的没有其他选择。这里有两种你可以尝试的方法：

+   猜测并检查

+   手动采样数据

猜测并检查的方法并不复杂。如果你有良好命名的列，例如产品描述、销售额等，你可以尝试使用名称来推断每个列包含的数据类型。如果你在运行我们看到的计算时遇到数据类型错误，只需更新模式并重新开始。这种方法的优势在于你可以快速轻松地尝试不同的模式，但缺点是如果由于数据类型问题而不断失败，可能需要不断地重新启动你的计算，这可能会变得繁琐。

手动采样方法旨在更加复杂，但可能需要更多的时间来扫描一些数据以进行配置。然而，如果你计划无论如何都要分析数据集，那么这并不是“浪费”的时间，因为在创建模式的同时，你将熟悉数据。让我们看看我们如何做到这一点。

列表 4.6 构建通用模式

```
import numpy as np
import pandas as pd

dtype_tuples = [(x, np.str) for x in common_columns]
dtypes = dict(dtype_tuples)
dtypes

'''
Displays the following output:
{'Date First Observed': str,
 'Days Parking In Effect    ': str,
 'Double Parking Violation': str,
 'Feet From Curb': str,
 'From Hours In Effect': str,
 ...
}
''' 
```

首先，我们需要构建一个将列名映射到数据类型的字典。这是因为我们稍后要传递给此对象的 `dtype` 参数期望一个字典类型。为此，在 列表 4.6 中，我们首先遍历我们之前制作的 `common_columns` 列表，该列表包含所有四个 DataFrame 中可以找到的所有列名。我们将每个列名转换成一个包含列名和 `np.str` 数据类型的元组，其中 `np.str` 代表字符串。在第二行，我们将元组列表转换为字典，部分内容如下所示。现在我们已经构建了一个通用模式，我们可以将其应用于 `read_csv` 函数，以使用该模式将 `fy14` 数据加载到 DataFrame 中。

列表 4.7 使用显式模式创建 DataFrame

```
fy14 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2014__August_2013___June_2014_.csv', dtype=dtypes)

`with ProgressBar():`
 `display(fy14[common_columns].head())` 
```

列表 4.7 在第一次读取 2014 年数据文件时看起来大致相同。然而，这次我们指定了 `dtype` 参数，并传递了我们的模式字典。在底层发生的事情是 Dask 将禁用具有匹配键的 `dtype` 字典中的列的类型推断，并使用显式指定的类型。虽然只包括你想要更改的列是完全合理的，但最好在可能的情况下根本不依赖 Dask 的类型推断。在这里，我向你展示了如何为 DataFrame 中的所有列创建显式模式，并鼓励你在处理大型数据集时将其作为常规做法。使用这个特定的模式，我们告诉 Dask 假设所有列都是字符串。现在，如果我们再次尝试使用 `fy14[common_columns].head()` 查看 DataFrame 的前五行，Dask 不会抛出错误信息！但我们的工作还没有完成。我们现在需要查看每个列，并选择一个更合适的（如果可能的话）数据类型以最大化效率。让我们看看“车辆年份”列。

列表 4.8 检查车辆年份列

```
`with ProgressBar():`
 `print(`fy14['Vehicle Year'].unique().head(10))

# Produces the following output:

0    2013
1    2012
2       0
3    2010
4    2011
5    2001
6    2005
7    1998
8    1995
9    2003
Name: Vehicle Year, dtype: object 
```

在 列表 4.8 中，我们只是查看“车辆年份”列中包含的 10 个唯一值。看起来它们都是可以舒适地存储在 `uint16` 数据类型中的整数。`uint16` 是最合适的，因为年份不能是负值，而且这些年份太大，不能存储在 `uint8`（最大大小为 255）中。如果我们看到任何字母或特殊字符，我们就不需要进一步分析这个列。我们之前选择的字符串数据类型将是该列唯一适合的数据类型。

需要注意的一件事是，10 个唯一值的样本可能不足以确定没有需要考虑的边缘情况。您可以使用 `.compute()` 而不是 `.head()` 来获取所有唯一值，但如果您查看的特定列具有高度的唯一性（例如主键或高维类别），这可能不是一个好主意。10-50 个唯一样本的范围在大多数情况下都对我很有帮助，但有时您仍然会遇到需要返回并调整数据类型的边缘情况。

由于我们考虑整数数据类型可能适用于此列，我们需要检查一件事：此列中是否有任何缺失值？如您之前所学，Dask 使用 `np.nan` 来表示缺失值，这被视为一个浮点类型对象。不幸的是，`np.nan` 不能被转换为或强制转换为整数 `uint16` 数据类型。在下一章中，我们将学习如何处理缺失值，但到目前为止，如果我们遇到有缺失值的列，我们需要确保该列将使用可以支持 `np.nan` 对象的数据类型。这意味着如果车辆年份列包含任何缺失值，我们将需要使用 `float32` 数据类型，而不是我们最初认为合适的 `uint16` 数据类型，因为 `uint16` 无法存储 `np.nan`。

列表 4.9 检查车辆年份列是否存在缺失值

```
with ProgressBar():
    print(fy14['Vehicle Year'].isnull().values.any().compute())

# Produces the following output:
True 
```

在 列表 4.9 中，我们使用了 `isnull` 方法，该方法检查指定列中每个值的 `np.nan` 存在情况。如果找到 `np.nan`，则返回 `True`，如果没有找到，则返回 `False`，然后将所有行的检查汇总为一个布尔 Series。通过 `.values.any()` 连接，布尔 Series 被简化为单个 `True`（如果至少有一行是 `True`），或者 `False`（如果没有一行是 `True`）。这意味着如果 列表 4.9 中的代码返回 `True`，则车辆年份列中至少有一行缺失。如果它返回 `False`，则表示车辆年份列中没有缺失数据。由于车辆年份列中存在缺失值，我们必须使用 `float32` 数据类型而不是 `uint16` 数据类型。

现在，我们应该对剩余的 42 个列重复此过程。为了简洁起见，我已经为您完成了这项工作。在这种情况下，我们也可以使用 Kaggle 网页上发布的数据字典（在 [`www.kaggle.com/new-york-city/nyc-parking-tickets/data`](https://www.kaggle.com/new-york-city/nyc-parking-tickets/data)）来帮助加快这一过程。

列表 4.10 纽约市停车罚单数据的最终模式

```
dtypes = {
 'Date First Observed': np.str,
 'Days Parking In Effect    ': np.str,
 'Double Parking Violation': np.str,
 'Feet From Curb': np.float32,
 'From Hours In Effect': np.str,
 'House Number': np.str,
 'Hydrant Violation': np.str,
 'Intersecting Street': np.str,
 'Issue Date': np.str,
 'Issuer Code': np.float32,
 'Issuer Command': np.str,
 'Issuer Precinct': np.float32,
 'Issuer Squad': np.str,
 'Issuing Agency': np.str,
 'Law Section': np.float32,
 'Meter Number': np.str,
 'No Standing or Stopping Violation': np.str,
 'Plate ID': np.str,
 'Plate Type': np.str,
 'Registration State': np.str,
 'Street Code1': np.uint32,
 'Street Code2': np.uint32,
 'Street Code3': np.uint32,
 'Street Name': np.str,
 'Sub Division': np.str,
 'Summons Number': np.uint32,
 'Time First Observed': np.str,
 'To Hours In Effect': np.str,
 'Unregistered Vehicle?': np.str,
 'Vehicle Body Type': np.str,
 'Vehicle Color': np.str,
 'Vehicle Expiration Date': np.str,
 'Vehicle Make': np.str,
 'Vehicle Year': np.float32,
 'Violation Code': np.uint16,
 'Violation County': np.str,
 'Violation Description': np.str,
 'Violation In Front Of Or Opposite': np.str,
 'Violation Legal Code': np.str,
 'Violation Location': np.str,
 'Violation Post Code': np.str,
 'Violation Precinct': np.float32,
 'Violation Time': np.str
} 
```

列表 4.10 包含了纽约市停车罚单数据的最终模式。让我们使用它来重新加载所有四个 DataFrame，然后将所有四年的数据合并到一个最终的 DataFrame 中。

列表 4.11 将模式应用于所有四个 DataFrame

```
data = dd.read_csv('nyc-parking-tickets/*.csv', dtype=dtypes, usecols=common_columns) 
```

在列表 4.11 中，我们重新加载数据并应用我们创建的模式。请注意，我们不再将四个单独的文件加载到四个单独的数据框中，而是现在通过使用`*`通配符将 nyc-parking-tickets 文件夹中包含的所有 CSV 文件加载到一个单独的数据框中。Dask 提供这种便利，因为将大型数据集拆分成多个文件是很常见的，尤其是在分布式文件系统中。和之前一样，我们将最终的架构传递给`dtype`参数，现在我们还把我们要保留的列的列表传递给`usecols`参数。`usecols`接受一个列名列表，并从结果数据框中删除任何未在列表中指定的列。由于我们只关心分析我们拥有的所有四年数据，我们将选择简单地忽略所有四年都不共有的列。

`usecols`是一个有趣的参数，因为如果你查看 Dask API 文档，它并没有列出。这也许不是立即显而易见的，但这是因为该参数来自 Pandas。由于 Dask 数据框的每个分区都是一个 Pandas 数据框，你可以通过`*args`和`**kwargs`接口传递任何 Pandas 参数，它们将控制构成每个分区的底层 Pandas 数据框。这个接口也是你可以控制诸如应该使用哪种列分隔符、数据是否有标题等事情的方式。`read_csv`的 Pandas API 文档及其许多参数可以在[`pandas.pydata.org/pandas-docs/stable/generated/pandas.read_csv.html`](http://pandas.pydata.org/pandas-docs/stable/generated/pandas.read_csv.html)找到。

我们现在已经读取了数据，我们准备清理和分析这个数据框。如果你数一数行数，我们就有超过 4230 万起停车违规行为要探索！然而，在我们深入之前，我们还将查看与其他存储系统的接口以及数据写入。现在我们将查看从关系型数据库系统中读取数据。

## 4.2 从关系型数据库读取数据

从关系型数据库系统（RDBMS）读取数据到 Dask 相当简单。实际上，你可能会发现与 RDBMS 接口的最繁琐部分是设置和配置你的 Dask 环境以实现这一点。由于生产环境中使用的 RDBMS 种类繁多，我们无法在这里涵盖每个系统的具体细节。但是，对于你正在工作的特定 RDBMS，网上有大量的文档和支持。重要的是要注意，当在多节点集群中使用 Dask 时，你的客户端机器不是唯一需要访问数据库的机器。每个工作节点都需要能够访问数据库服务器，因此安装正确的软件并配置集群中的每个节点以实现这一点非常重要。

Dask 使用 SQL Alchemy 库与 RDBMS 交互，我建议使用 pyodbc 库来管理你的 ODBC 驱动程序。这意味着你需要为集群中的每台机器安装和配置 SQL Alchemy、pyodbc 以及特定 RDBMS 的 ODBC 驱动程序，以便 Dask 能够正确工作。要了解更多关于 SQL Alchemy 的信息，你可以查看 [www.sqlalchemy.org/library.html](http://www.sqlalchemy.org/library.html)。同样，你可以在 [`github.com/mkleehammer/pyodbc/wiki`](https://github.com/mkleehammer/pyodbc/wiki) 上了解更多关于 pyodbc 的信息。

列表 4.12 将 SQL 表读入 Dask DataFrame

```
username = 'jesse'
password = 'DataScienceRulez'
hostname = 'localhost'
database_name = 'DSAS'
odbc_driver = 'ODBC+Driver+13+for+SQL+Server'

connection_string = 'mssql+pyodbc://{0}:{1}@{2}/{3}?driver={4}'.format(username, password, hostname, database_name, odbc_driver)

data = dd.read_sql_table('violations', connection_string, index_col='Summons Number') 
```

在 列表 4.12 中，我们首先通过构建连接字符串来设置与数据库服务器的连接。对于这个特定的例子，我正在使用 Mac 上的官方 SQL Server Docker 容器中的 SQL Server。你的连接字符串可能根据你运行的数据库服务器和操作系统而有所不同。最后一行演示了如何使用 `read_sql_table` 函数连接到数据库并创建 DataFrame。第一个参数是你想要查询的数据库表名，第二个参数是连接字符串，第三个参数是作为 DataFrame 索引使用的列。这些是这个函数正常工作的三个必需参数。然而，你应该注意几个重要的假设。

首先，关于数据类型，你可能认为 Dask 直接从数据库服务器获取数据类型信息，因为数据库已经有一个定义好的模式。相反，Dask 会采样数据并推断数据类型，就像它在读取带有分隔符的文本文件时做的那样。然而，Dask 会顺序读取表中的前五行，而不是在数据集上随机采样数据。由于数据库确实有一个定义良好的模式，因此当从关系型数据库管理系统（RDBMS）读取数据时，Dask 的类型推断比从带有分隔符的文本文件读取数据时更为可靠。然而，它仍然不是完美的。由于数据可能是有序的，可能会出现边缘情况，导致 Dask 选择错误的数据类型。例如，一个字符串列可能有一些行，其中的字符串只包含数字（例如，“1456”，“2986”，等等）。如果数据以这种方式排序，只有这些类似数字的字符串出现在 Dask 推断数据类型时采样的样本中，它可能会错误地假设该列应该是整数数据类型而不是字符串数据类型。在这些情况下，你可能仍然需要像上一节中学到的那样进行一些手动模式调整。

第二个假设是数据应该如何分区。如果`index_col`（当前设置为`'Summons Number'`）是数值或日期/时间数据类型，Dask 将自动推断边界并基于 256 MB 的块大小（大于`read_csv`的 64 MB 块大小）对数据进行分区。然而，如果`index_col`不是数值或日期/时间数据类型，你必须指定分区数量或通过边界来分区数据。

列表 4.13 在非数值或日期/时间索引上进行均匀分区

```
data = dd.read_sql_table('violations', connection_string, index_col='Vehicle Color', npartitions=200) 
```

在列表 4.13 中，我们选择通过车辆颜色列对 DataFrame 进行索引，这是一个字符串列。因此，我们必须指定 DataFrame 应该如何分区。在这里，使用 npartitions 参数，我们告诉 Dask 将 DataFrame 分割成 200 个大小均匀的部分。或者，我们也可以手动指定分区的边界。

列表 4.14 在非数值或日期/时间索引上进行自定义分区

```
partition_boundaries = sorted(['Red', 'Blue', 'White', 'Black', 'Silver', 'Yellow'])

data = dd.read_sql_table('violations', connection_string, index_col='Vehicle Color', divisions=partition_boundaries) 
```

列表 4.14 展示了如何手动定义分区边界。需要注意的是，Dask 将这些边界用作按字母顺序排序的半闭区间。这意味着你不会只有包含其边界定义的颜色分区的数据。例如，因为绿色在蓝色和红色之间按字母顺序排列，绿色汽车将落入红色分区。所谓的“红色分区”实际上是所有按字母顺序大于蓝色且小于或等于红色的颜色。这最初可能并不直观，可能需要一些时间来适应。

当你只传递所需的最小参数时，Dask 做出的第三个假设是你想要选择表中的所有列。你可以使用`columns`参数来限制你获取的列，该参数的行为类似于`read_csv`中的`usecols`参数。虽然你可以在参数中使用 SQLAlchemy 表达式，但我建议你避免将任何计算卸载到数据库服务器，因为这样你会失去 Dask 为你提供的并行化计算的优势。

列表 4.15 选择列子集

```
# Equivalent to:
# SELECT [Summons Number], [Plate ID], [Vehicle Color] FROM dbo.violations
column_filter = ['Summons Number', 'Plate ID', 'Vehicle Color']
data = dd.read_sql_table('violations', connection_string, index_col='Summons Number', columns=column_filter) 
```

列表 4.15 展示了如何向连接查询添加列过滤器。在这里，我们创建了一个存在于表中的列名列表；然后我们将它们传递给 columns 参数。即使你在查询视图而不是表，你也可以使用列过滤器。

提供最小参数所做的第四个也是最后一个假设是模式选择。当我说“模式”时，我并不是指 DataFrame 使用的数据类型；我指的是 RDBMS 用来将表分组到逻辑集群（例如数据仓库中的 `dim/fact` 或事务数据库中的 `sales`、`hr` 等）的数据库模式对象。如果您不提供模式，数据库驱动程序将使用平台的默认模式。对于 SQL Server，这会导致 Dask 在 `dbo` 模式中查找违规表。如果我们把表放在不同的模式中，比如叫做 `chapterFour` 的模式，我们会收到“找不到表”的错误。

列表 4.16 指定数据库模式

```
# Equivalent to:
# SELECT * FROM chapterFour.violations
data = dd.read_sql_table('violations', connection_string, index_col='Summons Number', schema='chapterFour') 
```

列表 4.16 展示了如何在 Dask 中选择特定的模式。将模式名称传递给 `schema` 参数将导致 Dask 使用提供的数据库模式而不是默认模式。

与 `read_csv` 类似，Dask 允许您将参数传递给底层调用 Pandas `read_sql` 函数，该函数在分区级别用于创建 Pandas DataFrame。我们已经在这里涵盖了所有最重要的函数，但如果您需要额外的定制程度，请查看 Pandas `read_sql` 函数的 API 文档。所有参数都可以使用 Dask DataFrame 提供的 `*args` 和 `**kwargs` 接口进行操作。现在我们将看看 Dask 如何处理分布式文件系统。

## 4.3 从 HDFS 和 S3 读取数据

虽然在您的工作中遇到的大多数数据集很可能存储在关系数据库中，但强大的替代品正迅速增长其受欢迎程度。最值得注意的是从 2006 年开始的分布式文件系统技术的发展。由 Apache Hadoop 和亚马逊的简单存储系统（简称 S3）等技术驱动，分布式文件系统为文件存储带来了与分布式计算为数据处理带来的相同好处：提高吞吐量、可扩展性和健壮性。将分布式计算框架与分布式文件系统技术结合使用是一种和谐的组合：在最先进的分布式文件系统中，例如 Hadoop 分布式文件系统（HDFS），节点了解数据本地性，允许计算被发送到数据而不是数据被发送到计算资源。这节省了大量时间和网络上的往返通信。图 4.7 展示了为什么保持数据隔离，以便单个节点可以有一些性能影响。

![c04_07.eps](img/c04_07.png)

图 4.7 在没有分布式文件系统的情况下运行分布式计算

需要将数据分块并传输到集群中的其他节点，这导致了显著的瓶颈。在这种配置下，当 Dask 读取数据时，它将像往常一样对 DataFrame 进行分区，但其他工作节点无法进行任何工作，直到数据分区被发送到它们那里。由于这些 64 MB 的大小块通过网络传输需要一些时间，因此总计算时间将因数据在拥有数据的节点和其他工作节点之间来回传输所需的时间而增加。如果集群的规模有任何显著的增长，这个问题将变得更加严重。如果我们有数百（或更多）个工作节点同时争夺数据块，数据节点的网络堆栈可能会很容易因为请求而饱和，速度变得极慢。这两个问题都可以通过使用分布式文件系统来缓解。图 4.8 展示了如何通过将数据分布到工作节点来使过程更加高效。

![c04_08.eps](img/c04_08.png)

图 4.8 在分布式文件系统上运行分布式计算

与仅在单个节点上保留数据以造成瓶颈不同，分布式文件系统会提前将数据分块并分散到多台机器上。在许多分布式文件系统中，存储数据块/分区的冗余副本是标准做法，既为了可靠性也为了性能。从可靠性的角度来看，将每个分区存储三份（这是一个常见的默认配置）意味着必须有两台不同的机器同时出现故障，才会发生数据丢失。在短时间内两台机器同时出现故障的概率远低于一台机器出现故障的概率，因此这增加了额外的安全层，而额外存储的成本却很小。

从性能的角度来看，将数据分散到整个集群中，使得包含数据的节点更有可能在请求时可用以运行计算。或者，如果持有该分区的所有工作节点都已经忙碌，其中一个可以将数据发送到另一个工作节点。在这种情况下，分散数据可以避免任何单个节点因为数据请求而饱和。如果一个节点正忙于提供大量数据，它可以将一些请求卸载到其他持有所需数据的节点。 图 4.9 阐述了为什么数据本地分布式文件系统具有更大的优势。

![c04_09.eps](img/c04_09.png)

图 4.9 将计算任务发送到数据

控制分布式计算编排的节点（称为 *driver*）知道它想要处理的数据位于几个位置，因为分布式文件系统维护着系统内数据的目录。它首先会询问拥有数据的本地机器是否忙碌。如果某个节点不忙碌，驱动器将指示工作节点执行计算。如果所有节点都忙碌，驱动器可以选择等待直到某个工作节点空闲，或者指示另一个空闲的工作节点远程获取数据并运行计算。HDFS 和 S3 是最受欢迎的分布式文件系统之一，但它们在我们的用途上有一个关键的区别：HDFS 是设计为允许计算在提供数据的同一节点上运行，而 S3 则不是。亚马逊设计了 S3 作为一种仅专注于文件存储和检索的专用网络服务。在 S3 服务器上执行应用程序代码是完全不可能的。这意味着当你处理存储在 S3 中的数据时，你将始终需要将分区从 S3 传输到 Dask 工作节点以进行处理。现在让我们看看我们如何使用 Dask 从这些系统中读取数据。

列表 4.17 从 HDFS 读取数据

```
data = dd.read_csv('hdfs://localhost/nyc-parking-tickets/*.csv', dtype=dtypes, usecols=common_columns) 
```

在 列表 4.17 中，我们有一个 `read_csv` 调用，现在应该看起来非常熟悉了。实际上，唯一改变的是文件路径。在文件路径前加上 `hdfs://` 告诉 Dask 在 HDFS 集群上查找文件，而不是在本地文件系统中查找，而 `localhost` 指示 Dask 应该查询本地 HDFS NameNode 以获取文件位置信息。

所有之前你学到的关于 `read_csv` 的参数都可以在这里使用。这样，Dask 使得与 HDFS 的工作变得极其简单。唯一的额外要求是，你需要在每个 Dask 工作节点上安装 hdfs3 库。这个库允许 Dask 与 HDFS 进行通信；因此，如果你没有安装这个包，这个功能将无法工作。你可以简单地使用 pip 或 conda 安装这个包（hdfs3 位于 conda-forge 频道）。

列表 4.18 从 S3 读取数据

```
data = dd.read_csv('s3://my-bucket/nyc-parking-tickets/*.csv', dtype=dtypes, usecols=common_columns) 
```

在 列表 4.18 中，我们的 `read_csv` 调用（再次）几乎与 列表 4.17 完全相同。然而，这次我们给文件路径加上了 `s3://` 前缀，以告诉 Dask 数据位于 S3 文件系统中，而 `my-bucket` 让 Dask 知道在名为 `my-bucket` 的 AWS 账户关联的 S3 桶中查找文件。

为了使用 S3 功能，您必须在每个 Dask 工作节点上安装 s3fs 库。类似于 hdfs3，这个库可以通过 pip 或 conda（来自 conda-forge 频道）简单地安装。最终要求是每个 Dask 工作节点都正确配置以与 S3 进行身份验证。s3fs 使用 boto 库与 S3 进行通信。您可以在 [`boto.cloudhackers.com/en/latest/getting_started.html`](http://boto.cloudhackers.com/en/latest/getting_started.html) 上了解更多有关配置 boto 的信息。最常见的 S3 身份验证配置是使用 AWS 访问密钥和 AWS 秘密访问密钥。与其将这些密钥注入到您的代码中，不如使用环境变量或配置文件设置这些值。Boto 会自动检查环境变量和默认配置路径，因此无需直接将身份验证凭据传递给 Dask。否则，与使用 HDFS 一样，对 `read_csv` 的调用允许您执行所有与在本地文件系统上操作相同的事情。Dask 真正简化了与分布式文件系统的交互！

现在您已经有一些使用不同存储系统的经验，我们将通过讨论一种对快速计算非常有用的特殊文件格式来结束本章的“读取数据”部分。

## 4.4 以 Parquet 格式读取数据

CSV 和其他定界文本文件因其简单性和可移植性而很受欢迎，但它们并不是真正针对最佳性能进行优化的，尤其是在执行复杂的操作，如排序、合并和聚合时。虽然各种文件格式试图以多种方式提高效率，但结果参差不齐，其中较新的、知名度较高的文件格式之一是 Apache Parquet。Parquet 是由 Twitter 和 Cloudera 联合开发的高性能列式存储格式，其设计考虑到了在分布式文件系统上的使用。其设计在文本格式之上带来了几个关键优势：更高效的 IO 使用、更好的压缩和严格的类型。图 4.10 展示了 Parquet 格式与类似 CSV 的行导向存储方案在数据存储方面的差异。

![c04_10.eps](img/c04_10.png)

图 4.10 Parquet 结构与定界文本文件的比较

使用行格式时，值根据数据的行位置在磁盘和内存中顺序存储。考虑一下如果我们想要对 *x* 执行聚合函数，比如求平均值，我们会做什么。为了收集 *x* 的所有值，我们需要扫描 10 个值才能得到我们想要的 4 个值。这意味着我们花费更多的时间等待 I/O 完成，只是为了丢弃从磁盘读取的超过一半的值。与此相比，列格式：在那个格式中，我们只需简单地获取 *x* 值的连续块，就能得到我们想要的四个值。这种查找操作要快得多，也更有效率。

应用数据列向分块技术的另一个显著优势是，数据现在可以按列进行分区和分布。这导致 shuffle 操作更快、更高效，因为只需要传输操作所需的列，而不是整个行。

最后，高效的压缩也是 Parquet 的一大优势。在列向数据中，可以对单个列应用不同的压缩方案，从而使数据以最有效的方式压缩。Python 的 Parquet 库支持许多流行的压缩算法，如 gzip、lzo 和 snappy。

要使用 Dask 中的 Parquet，你需要确保你已经安装了 fastparquet 或 pyarrow 库，这两个库都可以通过 pip 或 conda（conda-forge）安装。我通常会推荐使用 pyarrow 而不是 fastparquet，因为它对序列化复杂嵌套数据结构的支持更好。你还可以安装你想要的压缩库，例如 python-snappy 或 python-lzo，这些库也通过 pip 或 conda（conda-forge）提供。现在让我们再次查看 NYC 停车罚单数据集的读取操作，以 Parquet 格式。作为旁注，我们将在整本书中广泛使用 Parquet 格式，在下一章中，你将把一些 NYC 停车罚单数据集写入 Parquet 格式。因此，你将多次看到 `read_parquet` 方法！这次讨论只是为了简单地让你看看如何使用该方法。现在，不再拖延，这就是如何使用 `read_parquet` 方法。

列表 4.19 读取 Parquet 数据

```
data = dd.read_parquet('nyc-parking-tickets-prq') 
```

列表 4.19 简单到极致！`read_parquet` 方法用于从一个或多个 Parquet 文件中创建 Dask DataFrame，唯一必需的参数是路径。注意这个调用可能看起来有些奇怪的地方：`nyc-parking-tickets-prq` 是一个目录，而不是一个文件。这是因为以 Parquet 格式存储的数据集通常在磁盘上预先分区，从而产生可能成百上千个单独的文件。Dask 提供了这个方法以方便您不必手动创建一个长的文件名列表来传递。如果您想指定单个 Parquet 文件，也可以在路径中指定，但更常见的是将 Parquet 数据集作为文件目录而不是单个文件来引用。

列表 4.20 从分布式文件系统中读取 Parquet 文件

```
data = dd.read_parquet('hdfs://localhost/nyc-parking-tickets-prq')

# OR

data = dd.read_parquet('s3://my-bucket/nyc-parking-tickets-prq') 
```

列表 4.20 展示了如何从分布式文件系统中读取 Parquet 文件。与分隔文本文件类似，唯一的区别是指定一个分布式文件系统协议，例如 `hdfs` 或 `s3`，并指定数据的相关路径。

Parquet 以预定义的模式存储，因此没有选项可以更改数据类型。Dask 给您提供的唯一真正相关的选项来控制导入 Parquet 数据是列过滤器索引选择。它们的工作方式与其他文件格式相同。默认情况下，它们将从与数据一起存储的模式中推断出来，但您可以通过手动传递相关参数的值来覆盖该选择。

列表 4.21 指定 Parquet 读取选项

```
columms = ['Summons Number', 'Plate ID', 'Vehicle Color']

data = dd.read_parquet('nyc-parking-tickets-prq', columns=columns, index='Plate ID') 
```

在 列表 4.21 中，我们选择了一些想要从数据集中读取的列，并将它们放入一个名为 `columns` 的列表中。然后我们将列表传递给 `columns` 参数，并通过将 `Plate ID` 传递给 `index` 参数来指定用作索引的列。这将产生一个只包含这里显示的三个列，并按 `Plate ID` 列排序/索引的 Dask DataFrame。

我们已经介绍了几种将数据从各种系统和格式导入 Dask 的方法。正如您所看到的，DataFrame API 提供了多种灵活的方式来以相对简单的方式摄取结构化数据。在下一章中，我们将介绍基本的数据转换，并自然地以多种不同的方式将数据写回。

## 概述

+   使用 `columns` 属性可以检查 DataFrame 的列。

+   Dask 的数据类型推断不应依赖于大型数据集。相反，您应该根据常见的 NumPy 数据类型定义自己的模式。

+   Parquet 格式因其列式格式和高度可压缩性而提供良好的性能。尽可能地将您的数据集转换为 Parquet 格式。*  *# 5

清理和转换 DataFrame

**本章涵盖**

+   选择和过滤数据

+   创建和删除列

+   查找和修复缺失值的列

+   索引和排序 DataFrame

+   使用连接和并操作组合 DataFrame

+   将 DataFrame 写入分隔文本文件和 Parquet

在上一章中，我们为纽约市停车罚单数据集创建了一个模式，并成功地将数据加载到 Dask 中。现在我们准备对数据进行清洗，以便我们可以开始分析和可视化它！作为一个友好的提醒，图 5.1 展示了我们迄今为止所做的工作以及我们数据科学工作流程中的下一步。

![c05_01.eps](img/c05_01.png)

图 5.1 使用 Python 和 Dask 进行数据科学的流程

数据清洗是任何数据科学项目的重要组成部分，因为数据中的异常值和离群值可能会对许多统计分析产生负面影响。这可能导致我们对数据的错误结论，并构建出随时间推移无法站立的机器学习模型。因此，在继续进行探索性分析之前，我们尽可能地对数据进行清洗是很重要的。

当我们致力于清洗和准备数据以进行分析时，你也会学到许多 Dask 提供的用于操作 DataFrame 的方法。鉴于 Dask DataFrame API 中许多方法的语法相似性，在本章中应该非常明显地看出 Dask DataFrame 由 Pandas DataFrame 组成。一些操作看起来完全相同，但我们也会看到一些操作由于 Dask 的分布式特性而有所不同，以及如何应对这些差异。

在我们开始工作之前，这里是对我们迄今为止导入数据到 Dask 的代码的回顾。如果你正在与本章一起工作，你需要运行此代码。

列表 5.1 导入纽约市停车罚单数据

```
import dask.dataframe as dd
from dask.diagnostics import ProgressBar
import numpy as np

dtypes = {
 'Date First Observed': np.str,
 'Days Parking In Effect    ': np.str,
 'Double Parking Violation': np.str,
 'Feet From Curb': np.float32,
 'From Hours In Effect': np.str,
 'House Number': np.str,
 'Hydrant Violation': np.str,
 'Intersecting Street': np.str,
 'Issue Date': np.str,
 'Issuer Code': np.float32,
 'Issuer Command': np.str,
 'Issuer Precinct': np.float32,
 'Issuer Squad': np.str,
 'Issuing Agency': np.str,
 'Law Section': np.float32,
 'Meter Number': np.str,
 'No Standing or Stopping Violation': np.str,
 'Plate ID': np.str,
 'Plate Type': np.str,
 'Registration State': np.str,
 'Street Code1': np.uint32,
 'Street Code2': np.uint32,
 'Street Code3': np.uint32,
 'Street Name': np.str,
 'Sub Division': np.str,
 'Summons Number': np.uint32,
 'Time First Observed': np.str,
 'To Hours In Effect': np.str,
 'Unregistered Vehicle?': np.str,
 'Vehicle Body Type': np.str,
 'Vehicle Color': np.str,
 'Vehicle Expiration Date': np.str,
 'Vehicle Make': np.str,
 'Vehicle Year': np.float32,
 'Violation Code': np.uint16,
 'Violation County': np.str,
 'Violation Description': np.str,
 'Violation In Front Of Or Opposite': np.str,
 'Violation Legal Code': np.str,
 'Violation Location': np.str,
 'Violation Post Code': np.str,
 'Violation Precinct': np.float32,
 'Violation Time': np.str
}

nyc_data_raw = dd.read_csv('nyc-parking-tickets/*.csv', dtype=dtypes, usecols=dtypes.keys()) 
```

列表 5.1 应该看起来非常熟悉。在前几行中，我们导入了本章所需的模块。接下来，我们加载了在第四章中创建的模式字典。最后，我们通过读取四个 CSV 文件、应用模式和选择我们在模式中定义的列（`usecols=dtypes.keys()`）来创建一个名为 `nyc_data_raw` 的 DataFrame。现在我们准备出发了！

## 5.1 与索引和轴一起工作

在第三章中，你学习了 Dask DataFrame 有三个结构元素：一个索引和两个轴（行和列）。为了刷新你的记忆，图 5.2 展示了 DataFrame 结构的视觉指南。

![c05_02.eps](img/c05_02.png)

图 5.2 DataFrame 的结构

### 5.1.1 从 DataFrame 中选择列

到目前为止，我们对纽约市停车罚单数据集的处理并不多，只是为每个列选择了合适的数据类型并将数据读入 Dask。现在数据已加载并准备好供我们开始探索，一个让我们轻松进入探索的好地方是学习如何导航 DataFrame 的索引和轴。让我们从简单的事情开始：选择和过滤列。

列表 5.2 从 DataFrame 中选择单个列

```
with ProgressBar():
    display(nyc_data_raw['Plate ID'].head())

# Produces the following output:
# 0    GBB9093
# 1    62416MB
# 2    78755JZ
# 3    63009MA
# 4    91648MC
# Name: Plate ID, dtype: object 
```

你已经多次看到 `head` 方法会检索 DataFrame 的前 *n* 行，但在那些例子中，我们检索了整个 DataFrame 的前 *n* 行。在 列表 5.2 中，你可以看到我们在 `nyc_data_raw` 的右侧放置了一对方括号 ([…])，并在那些方括号内指定了 DataFrame 的一个列名（车牌 ID）。列选择器接受字符串或字符串列表，并应用一个过滤器到 DataFrame 上，只返回请求的列。在这种情况下，因为我们只指定了一个列，所以返回的不是另一个 DataFrame。相反，我们得到的是一个 Series 对象，它类似于没有列轴的 DataFrame。你可以看到，就像 DataFrame 一样，Series 对象有一个索引，实际上是从 DataFrame 复制的。然而，在选择列时，你通常会想要返回多个列。列表 5.3 展示了如何从 DataFrame 中选择多个列，而 图 5.3 显示了列表的输出。

列表 5.3 使用内联列表从 DataFrame 中选择多个列

```
with ProgressBar():
    print(nyc_data_raw[['Plate ID', 'Registration State']].head()) 
```

![c05_03.png](img/c05_03.png)

图 5.3 列表 5.3 的输出

在这里，我们使用了 `head` 方法请求 Dask 返回“车牌 ID”列和“注册状态”列的前五行。列选择器可能看起来有点奇怪——为什么我们重复使用了方括号？那是因为我们正在创建一个字符串的内联列表。要返回多个列，你需要将一个列名（作为字符串）的列表传递给列选择器。外层的方括号对表示我们正在使用列选择器，而内层的方括号对是列名列表的内联构造器。你也可以传递一个存储为变量的列名列表。列表 5.4 应该会使列选择器和列表构造器的区别更加明显——注意，图 5.4 中显示的输出与 图 5.3 完全相同。

列表 5.4 使用声明列表从 DataFrame 中选择多个列

```
columns_to_select = ['Plate ID', 'Registration State']

with ProgressBar():
    display(nyc_data_raw[columns_to_select].head()) 
```

![c05_04.png](img/c05_04.png)

图 5.4 列表 5.4 的输出

由于我们首先创建了一个列名列表并将其存储到名为 `columns_to_select` 的变量中，我们可以将之前声明的列名列表传递给列选择器。关于列选择器的一个重要注意事项是：您引用的每个列名都必须存在于 DataFrame 中。这与我们在 DataFrame 构造函数的 `dtype` 和 `usecols` 参数中看到的先前行为相反。使用这些参数，我们可以传递一个列名列表，其中一些列名在数据中不存在，Dask 将简单地忽略这些列。另一方面，如果我们传递给列选择器的列名在 DataFrame 中不存在，Dask 将返回一个键错误。

### 5.1.2 从 DataFrame 中删除列

很常见的情况是，您可能不想选择一小部分列，而是想保留除了少数列之外的所有列。您可以使用您刚刚学到的列选择器方法来做这件事，但这会涉及大量的输入，尤其是如果您的 DataFrame 有很多像这样的列！幸运的是，Dask 提供了一种方法，可以为您选择性地从 DataFrame 中删除列，保留您指定的列之外的所有列。列表 5.5 展示了如何使用 `drop` 方法从 DataFrame 中删除违规代码列，新的 DataFrame 的输出可以在 图 5.5 中看到。

列表 5.5 从 DataFrame 中删除单个列

```
with ProgressBar():
    display(nyc_data_raw.drop('Violation Code', axis=1).head()) 
```

![c05_05.png](img/c05_05.png)

图 5.5 列表 5.5 的输出

与列选择器类似，`drop` 方法接受单个字符串或字符串列表，表示您希望删除的列名。注意，我们必须指定删除操作应在轴 1（列）上执行，因为我们想从 DataFrame 中删除一列。

由于 Dask 操作默认为轴 0（行），如果我们没有指定 `axis=1`，则删除操作的预期行为将是尝试找到并删除索引为“违规代码”的行。这正是 Pandas 的行为。但是，这种行为尚未在 Dask 中实现。相反，如果您忘记指定 `axis=1`，您将收到一个错误消息，表明 `NotImplementedError: Drop currently only works for axis=1`。

与在列选择器中指定多个列类似，您也可以指定要删除的多个列。此操作对 DataFrame 的影响可以在 图 5.6 中看到。

列表 5.6 从 DataFrame 中删除多个列

```
violationColumnNames = list(filter(lambda columnName: 'Violation' in columnName, nyc_data_raw.columns))

with ProgressBar():
    display(nyc_data_raw.drop(violationColumnNames, axis=1).head()) 
```

![c05_06.png](img/c05_06.png)

图 5.6 列表 5.6 的输出

在 列表 5.6 中，我们在列列表生成方面变得有些复杂。我们决定删除任何列名中包含“Violation”一词的列。在第一行，我们定义了一个匿名函数来检查每个列名中是否存在“Violation”，并将其应用于 `nyc_data_raw.columns` 列表（该列表包含 `nyc_data_raw` DataFrame 的所有列名）使用 `filter` 函数。然后，我们将匹配我们的筛选条件的列名列表传递给 `nyc_data_raw` DataFrame 的 `drop` 方法。总的来说，该操作将从结果 DataFrame 中删除 13 列。

现在你已经看到了两种从 Dask DataFrame 中选择子集列的方法，你可能想知道，我应该何时使用 `drop` 和何时使用列选择器？从性能角度来看，它们是等效的，所以这实际上归结为你是否打算删除比想要保留的列更多的列。如果你打算删除比想要保留的列更多的列（例如，你想要保留 2 列并删除 42 列），使用列选择器将更方便。相反，如果你打算保留比想要删除的列更多的列（例如，你想要保留 42 列并删除 2 列），使用 `drop` 方法将更方便。

### 5.1.3 在 DataFrame 中重命名列

现在，关于列导航的最后一件事是重命名列。有时你可能正在处理数据，其标题中的列名描述性/友好性不强，而你想要对其进行清理。幸运的是，在纽约市停车罚单数据集中，我们确实有相当不错的列名，但我们将查看一个示例，说明如何在将来需要时重命名列。在下面的列表中，我们使用 `rename` 方法将车牌 ID 列的名称更改为车牌，并且可以看到这一结果在 图 5.7 中。

列表 5.7 重命名列

```
nyc_data_renamed = nyc_data_raw.rename(columns={'Plate ID':'License Plate'})
nyc_data_renamed 
```

![c05_07.eps](img/c05_07.png)

图 5.7 列表 5.7 的输出

`columns` 参数简单地接受一个字典，其中键是旧列名，值是新列名。Dask 将进行一对一的交换，返回具有新列名的 DataFrame。未在字典中指定的列将不会被重命名或删除。请注意，这些操作不会更改磁盘上的源数据，只会更改 Dask 在内存中持有的数据。在本章的后面部分，我们将介绍如何将修改后的数据写回磁盘。

### 5.1.4 从 DataFrame 中选择行

接下来，我们将看看如何跨行轴选择数据。在本章的后面部分，我们将讨论搜索和过滤行，这是在行轴上导航的更常见方式。但你也可能遇到你知道要检索的行范围的情况，在这种情况下，通过索引选择数据是获取数据的一种适当方式。这通常发生在你的数据按日期或时间索引时。请注意，索引不需要是唯一的，因此你可以使用索引来选择数据块。例如，你可能想获取 2015 年 4 月到 2015 年 11 月之间发生的所有行。就像在关系型数据库中的聚集索引一样，通过索引选择数据比搜索和过滤方法提供了性能提升。这主要是因为 Dask 按索引顺序存储和划分数据。因此，当寻求特定信息时，Dask 不必扫描整个数据集以确保返回你请求的所有数据。在下面的列表中，我们使用 `loc` 方法指定要检索的行索引，输出显示在 图 5.8 中。

列表 5.8 通过索引获取单行

```
with ProgressBar():
    display(nyc_data_raw.loc[56].head(1)) 
```

由于 DataFrame 还未按特定列进行索引，因此我们选择的索引是 DataFrame 的默认顺序数字索引（从 0 开始）。这意味着如果我们从第一行开始计数，我们已经检索了 DataFrame 中的第 56 行。`loc` 在语法上与列选择器相似，因为它使用方括号来接受参数。然而，与列选择器不同的是，它不接受值列表。你可以传递单个值或使用 Python 的标准切片符号传递值范围。

![c05_08.png](img/c05_08.png)

图 5.8 列表 5.8 的输出

列表 5.9 通过索引获取行的连续切片

```
with ProgressBar():
    display(nyc_data_raw.loc[100:200].head(100)) 
```

列表 5.9 展示了使用切片返回 100 到 200 之间的行。这与在纯 Python 中切片列表或数组时的表示法相同。使用这种切片符号访问行的一个影响是返回的行将是连续的。正如我们已经看到的，`drop` 函数在行轴上不起作用，因此没有方法可以仅选择例如第 1、3 和 5 行，而不使用过滤。然而，你可以从 Dask 中检索你想要的切片，并使用 Pandas 进行最终的过滤。

列表 5.10 使用 Dask 和 Pandas 过滤行的切片

```
with ProgressBar():
    some_rows = nyc_data_raw.loc[100:200].head(100)
some_rows.drop(range(100, 200, 2)) 
```

在列表 5.10 中，我们正在使用我们的 Dask DataFrame (`nyc_data_raw`) 获取索引 100 到 200 之间的行切片。使用 `head` 方法触发了 Dask 的计算，并将结果作为 Pandas DataFrame 返回。由于您正在选择一小部分数据，您也可以使用 `collect` 方法，但使用 `head` 方法是一个好习惯，以避免意外检索到太多数据。我们将此结果存储到一个名为 `some_rows` 的变量中。然后，我们使用 `some_rows`（它是一个 *Pandas* DataFrame）上的 `drop` 方法来删除每一行并显示结果。`drop` 方法在 Pandas 中实现了对行轴的操作，因此如果您需要从 DataFrame 中删除行，将您的 Dask 数据子集降低到 Pandas 是一个好主意。然而，请注意，如果您试图拉下的切片太大，无法适应您的计算机内存，操作将因内存不足错误而失败。因此，此方法仅适用于您正在处理相当小的 Dask DataFrame 的情况。否则，您将需要依赖我们将在本章稍后部分介绍的更高级的过滤方法。

现在您对数据的导航越来越得心应手，我们将进入数据清理过程中的一个重要步骤：在我们的数据集中查找和修复缺失值。

## 5.2 处理缺失值

经常会遇到由于数据收集过程中的缺陷、随着时间的推移而变化的需求或数据处理和存储问题而导致缺失值的数据库集。无论原因如何，您都需要决定如何消除这些数据质量问题。在修复缺失值时，您有三个选项可供选择：

+   从您的数据集中删除具有缺失数据的行/列。

+   将缺失值分配一个默认值。

+   补充缺失值。

例如，假设您有一个包含各种人身高测量的数据集，其中一些身高测量值缺失。根据您分析的目标，您可以选择丢弃缺失身高测量的记录，或者通过找到您拥有的测量值的算术平均值来假设这些人的身高约为平均水平。不幸的是，没有一种“万能药”的方法来选择处理缺失值最佳方法。这很大程度上取决于缺失数据的上下文和领域。一个好的经验法则是与将解释和使用您分析的利益相关者合作，共同制定一个在您试图解决的问题的上下文中最有意义的共识方法。然而，为了给您一些选择，我们将在本节中介绍如何执行所有三种方法。

### 5.2.1 在 DataFrame 中计算缺失值数量

我们首先来看看纽约停车罚单数据中哪些列有缺失值。

列表 5.11 按列计算缺失值的百分比

```
missing_values = nyc_data_raw.isnull().sum()

with ProgressBar():
    percent_missing = ((missing_values / nyc_data_raw.index.size) * 100).compute()
percent_missing

# Produces the following output:

Summons Number                        0.000000
Plate ID                              0.020867
Registration State                    0.000000
Plate Type                            0.000000
Issue Date                            0.000000
Violation Code                        0.000000
Vehicle Body Type                     0.564922
Vehicle Make                          0.650526
Issuing Agency                        0.000000
Street Code1                          0.000000
Street Code2                          0.000000
Street Code3                          0.000000
Vehicle Expiration Date               0.000002
Violation Location                   15.142846
Violation Precinct                    0.000002
Issuer Precinct                       0.000002
Issuer Code                           0.000002
Issuer Command                       15.018851
Issuer Squad                         15.022566
Violation Time                        0.019207
Time First Observed                  90.040886
Violation County                     10.154892
Violation In Front Of Or Opposite    15.953282
House Number                         16.932473
Street Name                           0.054894
Intersecting Street                  72.571929
Date First Observed                   0.000007
Law Section                           0.000007
Sub Division                          0.012412
Violation Legal Code                 84.970398
Days Parking In Effect               23.225424
From Hours In Effect                 44.821011
To Hours In Effect                   44.821004
Vehicle Color                         1.152299
Unregistered Vehicle?                88.484122
Vehicle Year                          0.000012
Meter Number                         81.115883
Feet From Curb                        0.000012
Violation Post Code                  26.532350
Violation Description                11.523098
No Standing or Stopping Violation    99.999998
Hydrant Violation                    99.999998
Double Parking Violation             99.999998
dtype: float64 
```

列表 5.11 看起来应该有点熟悉——我们在第二章的 2017 年数据上做了同样的事情。为了回顾这里发生的事情，第一行创建了一个新的 Series，其中包含每列缺失值的计数。`isnull`方法扫描每一行，如果找到缺失值则返回`True`，如果没有找到则返回`False`。`sum`方法计算所有`True`值的总数，从而给出每列缺失行的总数。然后，我们用`nyc_data_raw.index.size`除以 DataFrame 中的行数，并将每个值乘以 100。调用`compute`方法触发计算，并将结果存储为名为`percent_missing`的 Pandas Series。

### 5.2.2 删除包含缺失值的列

现在我们知道了我们要处理的内容，我们将开始删除任何超过 50%值缺失的列。

列表 5.12 删除超过 50%缺失值的列

```
columns_to_drop = list(percent_missing[percent_missing >= 50].index)
nyc_data_clean_stage1 = nyc_data_raw.drop(columns_to_drop, axis=1) 
```

在列表 5.12 中，我们首先过滤`percent_missing`序列，以找到具有 50%或更多缺失值的列的名称。这产生了一个看起来像这样的列表：

```
['Time First Observed',
 'Intersecting Street',
 'Violation Legal Code',
 'Unregistered Vehicle?',
 'Meter Number',
 'No Standing or Stopping Violation',
 'Hydrant Violation',
 'Double Parking Violation'] 
```

然后，我们使用上一节中学到的`drop`方法从 DataFrame 中删除列，并将结果保存为名为`nyc_data_clean_stage1`的 DataFrame。在这里，我们任意选择了 50%，但删除具有非常大量缺失数据的列是非常典型的。以“双停车违规”列为例：它的值有 99.9%是缺失的。保留这样的稀疏列不太可能给我们带来很多信息，因此我们将它从数据集中删除。

### 5.2.3 插补缺失值

当你的列中只有少量缺失数据时，删除包含缺失数据的行更为合适。不过，在我们这样做之前，我们将对“车辆颜色”列进行*插补*。*插补*意味着我们将使用我们已有的数据来合理猜测缺失数据可能是什么。在这种情况下，我们将找到数据集中出现频率最高的颜色。虽然这个假设可能并不总是成立，但使用数据集中出现频率最高的值可以最大化你选择正确的概率。

列表 5.13 插补缺失值

```
with ProgressBar():
    count_of_vehicle_colors = nyc_data_clean_stage1['Vehicle Color'].value_counts().compute()
most_common_color = count_of_vehicle_colors.sort_values(ascending=False).index[0]    ①  

nyc_data_clean_stage2 = nyc_data_clean_stage1.fillna({'Vehicle Color': most_common_color})    ②   
```

列表 5.13 旨在通过假设它们是数据集中最常见的颜色来填充“车辆颜色”列中的缺失值。使用分类变量的最常见元素或连续变量的算术平均值来填充缺失值是一种常见的处理缺失值的方法，可以最小化对数据统计分布的影响。在列表 5.13 的第一行，我们使用列选择器选择“车辆颜色”列，并使用`value_counts`方法，该方法计算数据的唯一出现次数。以下是`count_of_vehicle_colors`的内容：

```
GY       6280314
WH       6074770
WHITE    5624960
BK       5121030
BLACK    2758479
BL       2193035
GREY     1668739
RD       1383881
SILVE    1253287
...
MATH           1
MARY           1
$RY            1
Name: Vehicle Color, Length: 5744, dtype: int64 
```

如您所见，`value_counts` 的结果给我们一个包含每个颜色在索引中以及该颜色在数据中出现的次数的 Series。在 列表 5.13 的第二行中，我们将所有车辆颜色按出现频率从高到低排序，并获取出现频率最高的颜色的名称。如您所见，GY（灰色）是最常见的颜色代码，出现次数超过 620 万次。在 列表 5.13 的最后一行中，我们使用 `fillna` 方法用 GY 替换缺失的颜色。`fillna` 接受一个键值对字典，其中每个你想要填充的列的名称用作键，而你想要填充缺失值出现次数的内容用作值。在字典中未指定的列将不会被修改。

### 5.2.4 删除具有缺失数据的行

现在我们已经填充了车辆颜色列中的缺失值，我们将通过删除那些列中缺失值的行来处理其他低缺失值列。

列表 5.14 删除具有缺失数据的行

```
rows_to_drop = list(percent_missing[(percent_missing > 0) & (percent_missing < 5)].index)
nyc_data_clean_stage3 = nyc_data_clean_stage2.dropna(subset=rows_to_drop)    ①   
```

列表 5.14 从查找所有具有缺失值但缺失值不超过 5% 的列开始。我们将这个结果放入一个名为 `rows_to_drop` 的列表中。列表的内容如下：

```
['Plate ID',
 'Vehicle Body Type',
 'Vehicle Make',
 'Vehicle Expiration Date',
 'Violation Precinct',
 'Issuer Precinct',
 'Issuer Code',
 'Violation Time',
 'Street Name',
 'Date First Observed',
 'Law Section',
 'Sub Division',
 'Vehicle Color',
 'Vehicle Year',
 'Feet From Curb'] 
```

注意，我们不会删除这些列！我们只是会删除 DataFrame 中具有这些列缺失值的任何行。另外请注意，车辆颜色出现了。然而，因为我们将要应用我们的删除函数到 `nyc_data_clean_stage2`，所以不会有任何行因为缺失车辆颜色而被删除，因为它们已经被填充了。为了执行实际的删除，我们在 DataFrame 上使用 `dropna` 方法。如果我们不指定任何参数，`dropna` 将删除所有具有任何缺失值的行，所以请谨慎使用！`subset` 参数允许我们指定 Dask 将检查缺失值的列。如果一行在未指定的列中有缺失值，Dask 不会删除它们。

### 5.2.5 用默认值填充多个具有缺失值的列

现在我们几乎完成了。我们最后要做的就是用默认值填充我们剩余的具有缺失数据的列。我们需要确保的是，我们为列设置的默认值适合该列的数据类型。让我们检查我们还有哪些列需要清理以及它们的类型。

列表 5.15 查找剩余列的数据类型

```
remaining_columns_to_clean = list(percent_missing[(percent_missing >= 5) & (percent_missing < 50)].index)
nyc_data_raw.dtypes[remaining_columns_to_clean] 
```

我们在 列表 5.15 中要做的第一件事，就像之前的某些列表一样，是找到我们仍然需要清理的列。对于任何具有超过 5% 缺失值且少于 50% 缺失值的列，我们将用默认值填充缺失值。这些列的列表存储在 `remaining_columns_to_clean` 变量中，我们使用这个变量与 `nyc_data_raw` DataFrame 的 `dtypes` 参数一起找到每列的数据类型。以下是输出结果：

```
Violation Location                   object
Issuer Command                       object
Issuer Squad                         object
Violation County                     object
Violation In Front Of Or Opposite    object
House Number                         object
Days Parking In Effect               object
From Hours In Effect                 object
To Hours In Effect                   object
Violation Post Code                  object
Violation Description                object
dtype: object 
```

如你所见，我们剩下要清理的所有列都是字符串类型。你可能想知道为什么它们显示为 `object` 而不是 `np.str`。这只是外观上的问题——Dask 只会明确显示数值数据类型（`int`、`float` 等）。任何非数值数据类型都会显示为 `object`。我们将用字符串 “Unknown” 填充每个列，以表示该值缺失。我们将再次使用 `fillna` 来填充值，因此我们需要为每个列准备一个包含值的字典。

列表 5.16 构建 `fillna` 的值字典

```
unknown_default_dict = dict(map(lambda columnName: (columnName, 'Unknown'), remaining_columns_to_clean)) 
```

列表 5.16 展示了如何构建这个字典。我们只是简单地从 `remaining_columns_to_clean` 列表中取出每个值，并输出一个包含列名和字符串 “Unknown.” 的元组。最后，我们将元组列表转换为字典，得到一个看起来像这样的对象：

```
{'Days Parking In Effect    ': 'Unknown',
 'From Hours In Effect': 'Unknown',
 'House Number': 'Unknown',
 'Issuer Command': 'Unknown',
 'Issuer Squad': 'Unknown',
 'To Hours In Effect': 'Unknown',
 'Violation County': 'Unknown',
 'Violation Description': 'Unknown',
 'Violation In Front Of Or Opposite': 'Unknown',
 'Violation Location': 'Unknown',
 'Violation Post Code': 'Unknown'} 
```

现在我们有了代表每个要填充的列及其填充值的字典，我们可以将其传递给 `fillna`。

列表 5.17 使用默认值填充 DataFrame

```
nyc_data_clean_stage4 = nyc_data_clean_stage3.fillna(unknown_default_dict) 
```

简单明了。我们现在已经构建了最终的 DataFrame，`nyc_data_clean_stage4`，它是从 `nyc_data_raw` 开始，逐个应用四个缺失值处理技术到各个列中构建起来的。现在是我们检查工作的时候了。

列表 5.18 检查填充/删除操作的成功情况

```
with ProgressBar():
    print(nyc_data_clean_stage4.isnull().sum().compute())
nyc_data_clean_stage4.persist()

# Produces the following output:

Summons Number                       0
Plate ID                             0
Registration State                   0
Plate Type                           0
Issue Date                           0
Violation Code                       0
Vehicle Body Type                    0
Vehicle Make                         0
Issuing Agency                       0
Street Code1                         0
Street Code2                         0
Street Code3                         0
Vehicle Expiration Date              0
Violation Location                   0
Violation Precinct                   0
Issuer Precinct                      0
Issuer Code                          0
Issuer Command                       0
Issuer Squad                         0
Violation Time                       0
Violation County                     0
Violation In Front Of Or Opposite    0
House Number                         0
Street Name                          0
Date First Observed                  0
Law Section                          0
Sub Division                         0
Days Parking In Effect               0
From Hours In Effect                 0
To Hours In Effect                   0
Vehicle Color                        0
Vehicle Year                         0
Feet From Curb                       0
Violation Post Code                  0
Violation Description                0
dtype: int64 
```

在 列表 5.18 中，我们启动了计算过程，并得到了在应用所有转换后剩余缺失值的数量。看起来我们一切都搞定了！如果你在阅读代码的同时运行它，你可能已经注意到计算花费了一些时间。现在是一个保存 DataFrame 的好时机。记住，保存 DataFrame 将会预先计算你到目前为止所做的工作，并将其存储在内存中的处理状态中。这将确保我们在继续分析时不需要重新计算所有这些转换。列表 5.18 的最后一行回顾了如何做到这一点。现在我们已经处理完所有缺失值，我们将探讨一些清理看起来有误的值的方法。

## 5.3 数据重编码

与缺失值一样，在您的数据集中也可能存在一些实例，数据不是缺失的，但其有效性值得怀疑。例如，如果我们遇到了纽约市停车罚单数据集中一辆声称是 Rocky Road 颜色的车辆，这可能会引起一些怀疑。更有可能的是，停车执法官员在写罚单时心里想的是当地冰淇淋店的当日口味，而不是手头的工作！我们需要有一种方法来清理这些类型的数据异常，一种方法是将这些值重新编码为更可能的选择（例如最频繁的值或算术平均值），或者将异常数据放入其他类别。就像填充缺失数据的方法一样，与您分析的使用者讨论这一点并就识别和处理异常数据达成一致的计划是值得的。

Dask 提供了两种方法来重新编码值。

列表 5.19 获取“车牌类型”列的值计数

```
with ProgressBar():
    license_plate_types = nyc_data_clean_stage4['Plate Type'].value_counts().compute()
license_plate_types 
```

列表 5.19 再次使用了您在上一个章节中学到的`value_counts`方法。这里我们使用它来获取过去四年中记录的所有车牌类型的唯一计数。车牌类型列记录了所讨论的车辆是否为乘用车、商用车辆等。以下是计算结果的简略输出：

```
PAS    30452502
COM     7966914
OMT     1389341
SRF      394656
OMS      368952
      ...
SNO           2
Name: Plate Type, Length: 90, dtype: int64 
```

如您所见，绝大多数车牌类型是 PAS（乘用车）。与 COM（商用车辆）相结合，这两种车牌类型占整个 DataFrame 的超过 92%（大约 38M 行中的 41M 行）。然而，我们也可以看到有 90 种不同的车牌类型（长度：90）！让我们折叠“车牌类型”列，这样我们只有三种类型：PAS、COM 和其他。

列表 5.20 重新编码“车牌类型”列

```
condition = nyc_data_clean_stage4['Plate Type'].isin(['PAS', 'COM'])
plate_type_masked = nyc_data_clean_stage4['Plate Type'].where(condition, 'Other')
nyc_data_recode_stage1 = nyc_data_clean_stage4.drop('Plate Type', axis=1)
nyc_data_recode_stage2 = nyc_data_recode_stage1.assign(PlateType=plate_type_masked)
nyc_data_recode_stage3 = nyc_data_recode_stage2.rename(columns={'PlateType':'Plate Type'}) 
```

在列表 5.20 中，我们有很多事情要做。首先，我们需要构建一个布尔条件，我们将用它来与每一行进行比较。为了构建条件，我们使用`isin`方法。如果它检查的值包含在作为参数传递的对象列表中，则此方法将返回`True`。否则，它将返回`False`。当应用于整个“车牌类型”列时，它将返回一个包含`True`和`False`值的 Series。在下一行中，我们将`True`/`False`值的 Series 传递给`where`方法，并将其应用于“车牌类型”列。`where`方法保留所有`True`行的现有值，并用第二个参数中传递的值替换任何`False`行。这意味着任何没有 PAS 或 COM 车牌类型的行，其车牌类型将被替换为其他。这导致了一个新的 Series，我们将其存储在`plate_type_masked`变量中。

现在我们有了新的 Series，我们需要将其放回 DataFrame 中。为此，我们首先使用你之前见过几次的 `drop` 方法删除旧的 Plate Type 列。然后我们使用 `assign` 方法将 Series 添加到 DataFrame 中作为新列。因为 `assign` 方法使用 `**kwargs` 而不是字典来传递列名，就像许多其他基于列的方法一样，所以我们不能添加列名中包含空格的列。因此，我们创建名为“PlateType”的列，并使用本章 earlier 学习的 `rename` 方法将该列重命名为我们想要的名称。

现在我们查看值计数，你可以看到我们成功地将列合并了。

列表 5.21 重新编码后的值计数查看

```
with ProgressBar():
    display(nyc_data_recode_stage3['Plate Type'].value_counts().compute()) 
```

这里是输出结果的样子：

```
PAS      30452502
COM       7966914
Other     3418586
Name: Plate Type, dtype: int64 
```

现在看起来好多了！我们已经成功地将独特的车牌类别数量减少到三个。

我们可用的其他重新编码方法是 `mask` 方法。它的工作方式基本上与 `where` 方法相同，但有一个关键的区别：`where` 方法在传递给它的条件评估为 `False` 时替换值，而 `mask` 方法在传递给它的条件评估为 `True` 时替换值。为了举例说明如何使用这种方法，我们现在再次查看车辆颜色列，从检查该列的值计数开始：

```
GY       6280314
WH       6074770
WHITE    5624960
BK       5121030
          ...   
MARUE          1
MARUI          1
MBWC           1
METBL          1
METBK          1
MET/O          1
MERWH          1
MERON          1
MERL           1
MERG           1
MEDS           1
MDE            1
MD-BL          1
MCNY           1
MCCT           1
MBROW          1
MARVN          1
MBR            1
MAZOO          1
MAZON          1
MAXOO          1
MAX            1
MAWE           1
MAVEN          1
MAUL           1
MAU            1
MATOO          1
MATH           1
MARY           1
$RY            1
Name: Vehicle Color, Length: 5744, dtype: int64 
```

这个数据集包含超过 5,744 种独特颜色，但看起来有些颜色相当奇怪。在这个数据集中，超过 50% 的颜色只有单个条目，就像你在这里看到的许多条目一样。让我们通过将所有单色条目放入一个名为“其他”的类别中来减少独特颜色的数量。

列表 5.22 使用 `mask` 将独特颜色放入“其他”类别

```
single_color = list(count_of_vehicle_colors[count_of_vehicle_colors == 1].index)
condition = nyc_data_clean_stage4['Vehicle Color'].isin(single_color)
vehicle_color_masked = nyc_data_clean_stage4['Vehicle Color'].mask(condition, 'Other')
nyc_data_recode_stage4 = nyc_data_recode_stage3.drop('Vehicle Color', axis=1)
nyc_data_recode_stage5 = nyc_data_recode_stage4.assign(VehicleColor=vehicle_color_masked)
nyc_data_recode_stage6 = nyc_data_recode_stage5.rename(columns={'VehicleColor':'Vehicle Color'}) 
```

在 列表 5.22 中，我们首先通过过滤车辆颜色的值计数来获取我们数据集中只出现一次的所有颜色列表。然后，就像之前一样，我们使用 `isin` 方法构建一个 `True`/`False` 值的 Series。这将导致具有任何独特颜色的行返回 `True`，而没有独特颜色的行返回 `False`。我们将这个条件传递给 `mask` 方法，并附带 `Other` 作为替代值。这将返回一个 Series，其中具有任何独特颜色的所有行都将被替换为 `Other`，而没有独特颜色的行将保留其原始值。然后我们简单地遵循之前的过程将新列放回 DataFrame 中：删除旧列，添加新列，并将其重命名为我们想要的名称。

你可能想知道何时应该使用一种方法而不是另一种。它们在本质上都做同样的事情，并且具有相同的性能特征，但有时使用一种方法比另一种更方便。如果你有很多独特的值，但只想保留其中几个，使用`where`方法会更方便。相反，如果你有很多独特的值，但只想去除其中几个，使用`mask`方法会更方便。

现在你已经学习了一些用另一个静态值替换一个值的方法，我们将探讨一些更复杂的方法来使用函数创建派生列。

## 5.4 元素级操作

尽管你在上一节中学到的值重编码方法非常有用，你可能会经常使用它们，但了解如何创建由 DataFrame 中其他现有列派生的新列也是很好的。在结构化数据中，例如我们的纽约市停车罚单数据集，经常出现的一个场景是需要解析和处理日期/时间维度。在第四章中，当我们为数据集构建架构时，我们选择将日期列作为字符串导入。然而，为了正确地使用日期进行分析，我们需要将这些字符串转换为日期时间对象。Dask 允许你在读取数据时自动解析日期，但它对格式有些挑剔。另一种提供更多控制如何解析日期的方法是将日期列作为字符串导入，并在你的数据准备工作流程中手动解析它们。在本节中，我们将学习如何使用 DataFrame 上的 `apply` 方法来应用通用函数到我们的数据并创建派生列。更具体地说，我们将解析“发行日期”列，该列代表停车罚单的发行日期，并将该列转换为日期时间数据类型。然后我们将创建一个包含罚单发行月份和年份的新列，我们将在本章的后面再次使用它。考虑到这一点，让我们开始吧！

列表 5.23 解析“发行日期”列

```
from datetime import datetime
issue_date_parsed = nyc_data_recode_stage6['Issue Date'].apply(lambda x: datetime.strptime(x, "%m/%d/%Y"), meta=datetime)
nyc_data_derived_stage1 = nyc_data_recode_stage6.drop('Issue Date', axis=1)
nyc_data_derived_stage2 = nyc_data_derived_stage1.assign(IssueDate=issue_date_parsed)
nyc_data_derived_stage3 = nyc_data_derived_stage2.rename(columns={'IssueDate':'Issue Date'}) 
```

在列表 5.23 中，我们首先需要从 Python 的标准库中导入日期时间对象。然后，正如你在几个先前的例子中看到的，我们通过从我们的 DataFrame (`nyc_data_recode_stage6`) 中选择发行日期系列来创建一个新的 Series 对象，并使用 `apply` 方法执行转换。在这个特定的 `apply` 调用中，我们创建了一个匿名（lambda）函数，它从输入 Series 中取一个值，通过 `datetime.strptime` 函数运行它，并返回一个解析后的日期时间对象。`datetime.strptime` 函数简单地接受一个字符串作为输入，并使用指定的格式将其解析为日期时间对象。我们指定的格式是 `"%m/%d/%Y"`，相当于 mm/dd/yyyy 日期格式。关于 `apply` 方法的最后一点要注意的是我们必须指定的 `meta` 参数。Dask 尝试推断传递给它的函数的输出类型，但最好明确指定数据类型。在这种情况下，类型推断将失败，因此我们需要传递一个明确的日期时间数据类型。接下来的三行代码现在应该非常熟悉：drop、assign、rename——我们之前学到用来向 DataFrame 添加列的模式。让我们看看发生了什么。

列表 5.24 检查日期解析的结果

```
with ProgressBar():
    display(nyc_data_derived_stage3['Issue Date'].head()) 
```

查看该列，我们得到以下输出：

```
0   2013-08-04
1   2013-08-04
2   2013-08-05
3   2013-08-05
4   2013-08-08
Name: Issue Date, dtype: datetime64[ns] 
```

列不再是字符串类型——这正是我们想要的！现在让我们使用我们新的日期时间列来提取月份和年份。

列表 5.25 提取月份和年份

```
issue_date_month_year = nyc_data_derived_stage3['Issue Date'].apply(lambda dt: dt.strftime("%Y%m"), meta=int)
nyc_data_derived_stage4 = nyc_data_derived_stage3.assign(IssueMonthYear=issue_date_month_year)
nyc_data_derived_stage5 = nyc_data_derived_stage4.rename(columns={'IssueMonthYear':'Citation Issued Month Year'}) 
```

这次，在列表 5.25 中，我们再次基于 DataFrame 中的发行日期列创建一个新的 Series。然而，我们通过 apply 传递的函数现在使用 Python 日期时间对象的 `strftime` 方法从日期时间中提取月份和年份，并返回一个格式化的字符串。我们选择将月份/年份字符串格式化为“yyyyMM”，正如 `strftime` 参数所指定的。我们还指定该函数的输出类型为整数，如 `meta=int` 参数所示。最后，我们像往常一样遵循熟悉的 assign-rename 模式将列添加到 DataFrame 中。然而，我们不需要删除任何列，因为我们不想用这个新列替换现有的列。我们只需将其添加到 DataFrame 中其他列的旁边。现在让我们看看这个新列的内容。

列表 5.26 检查新派生列

```
with ProgressBar():
    display(nyc_data_derived_stage5['Citation Issued Month Year'].head()) 
```

查看该列，我们得到以下输出：

```
0    201308
1    201308
2    201308
3    201308
4    201308
Name: Citation Issued Month Year, dtype: object 
```

完美！这正是我们想要的：一个漂亮的月份/年份字符串表示，表示引用被发行。现在我们已经创建了此列，我们最终将用月份/年份替换我们的顺序数字索引！这将使我们能够轻松地按月份/年份查找引用，并在接下来的章节中做其他一些很酷的事情，比如查看月度票据引用的起伏。

## 5.5 过滤和重新索引 DataFrame

在本章的早期，你学习了如何使用`loc`方法通过索引切片查找值。然而，我们还有一些更复杂的方法可以使用布尔表达式来搜索和过滤数据。让我们看看如何找到 10 月份的所有引用。

列表 5.27 查找 10 月份发生的全部引用

```
months = ['201310','201410','201510','201610','201710']
condition = nyc_data_derived_stage5['Citation Issued Month Year'].isin(months)
october_citations = nyc_data_derived_stage5[condition]

with ProgressBar():
    display(october_citations.head()) 
```

在列表 5.27 中，我们首先创建了一个我们想要搜索的月份-年份组合列表（2013 年至 2017 年的 10 月）。然后我们使用熟悉的`isin`方法创建一个布尔序列，对于匹配`months`列表中月份-年份组合的每一行返回`True`，对于不匹配的每一行返回`False`。然后这个布尔序列被传递到选择器中。当结果被计算出来时，你会得到一个只包含 10 月份发生的引用的 DataFrame。

任何创建布尔序列的布尔表达式都可以这样使用。例如，如果我们不想选择某些月份，也许我们想要找到所有在给定日期之后发生的引用。我们可以使用 Python 内置的不等式运算符来完成这个任务。

列表 5.28 查找 2016 年 4 月 25 日之后的全部引用

```
bound_date = '2016-4-25'
condition = nyc_data_derived_stage5['Issue Date'] > bound_date
citations_after_bound = nyc_data_derived_stage5[condition]

with ProgressBar():
    display(citations_after_bound.head()) 
```

在列表 5.28 中，我们使用大于运算符来查找所有发行日期大于 2016-04-25 的记录。这些布尔过滤表达式也可以通过 AND(`&`)和 OR(`|`)运算符连接起来，创建相当复杂的过滤器！我们将在下一个代码列表中查看如何做到这一点，其中我们还将为我们的 DataFrame 创建一个自定义索引。

到目前为止，我们一直依赖 Dask 默认的数值索引来处理我们的数据集。到目前为止，这已经很好地为我们服务了，但我们已经到达了一个阶段，忽视使用更合适的索引的好处可能会引起一些严重的性能问题。这一点在我们想要合并多个 DataFrame 时尤为重要，这正是本章下一节我们将要讨论的内容。虽然可以合并索引不匹配的 DataFrame，但 Dask 必须扫描两个 DataFrame 中用于连接两个 DataFrame 的每个可能的唯一键的组合，这使得整个过程相当缓慢。当我们连接具有相同索引的、按索引顺序排序和分区的两个 DataFrame 时，连接操作要快得多。因此，为了准备我们的数据以便与其他数据集合并，我们将调整索引和分区以与另一个数据集对齐。

在 DataFrame 上设置索引将按指定列对整个数据集进行排序。虽然排序过程可能相当慢，但你可以将排序 DataFrame 的结果持久化，甚至可以将你的数据以排序的 Parquet 文件的形式写回磁盘，这样你只需要排序一次。要设置 DataFrame 上的索引，我们使用`set_index`方法。

列表 5.29 在 DataFrame 上设置索引

```
with ProgressBar():
 condition = (nyc_data_derived_stage5['Issue Date'] > '2014-01-01') & (nyc_data_derived_stage5['Issue Date'] <= '2017-12-31')    ①  
    nyc_data_filtered = nyc_data_derived_stage5[condition]
 nyc_data_new_index = nyc_data_filtered.set_index('Citation Issued Month Year')    ②   
```

在代码列表 5.29 中，我们正在使用本章前一部分创建的月份-年份列对 DataFrame 进行排序。这将返回一个新的按该列排序的 DataFrame，使我们能够更快地用于搜索、过滤和连接。如果你正在处理在存储之前已经排序的数据集，你可以传递可选参数`sorted=True`来告诉 Dask 数据已经排序。此外，你还有机会调整分区，类似于你之前学到的`repartition`选项。你可以使用`npartitions`参数指定一个分区数，以均匀分割数据，或者你可以使用`divisions`参数手动指定分区边界。由于我们已经按月份/年份排序了数据，让我们重新分区数据，以便每个分区包含一个月的数据。以下列表演示了如何进行此操作。

列表 5.30 按月份/年份重新分区数据

```
years = ['2014', '2015', '2016', '2017']
months = ['01','02','03','04','05','06','07','08','09','10','11','12']
divisions = [year + month for year in years for month in months]    ①  

with ProgressBar():
    nyc_data_new_index.repartition(divisions=divisions) \
 .to_parquet('nyc_data_date_index', compression='snappy')    ②  

nyc_data_new_index = dd.read_parquet('nyc_data_date_index')    ③   
```

在代码列表 5.30 中，我们首先生成一个月份/年份键的列表，该列表用于定义我们的分区方案（201401、201402、201403 等等）。接下来，我们将分区列表传递给`repartition`方法，将其应用于我们新索引的 DataFrame。最后，我们将结果写入 Parquet 文件，以避免在后续计算需要时重复排序数据，并将排序后的数据读入一个新的 DataFrame，称为`nyc_data_new_index`。现在我们已经为我们的 DataFrame 设置了索引，让我们通过讨论如何使用索引来合并 DataFrame 来结束本章。

## 5.6 连接和拼接 DataFrame

如果你之前使用过关系型数据库管理系统（RDBMS），例如 SQL Server，你很可能已经对连接和并集操作的力量有了认识。无论你是经验丰富的数据库管理员（DBA）还是刚开始接触数据工程，深入理解这些操作都是非常重要的，因为它们在分布式环境中提供了许多潜在的性能陷阱。首先，让我们简要回顾一下连接操作是如何工作的。图 5.9 展示了连接操作的视觉结果。

在连接操作中，两个数据对象（例如表和 DataFrame）通过将左侧对象中的列添加到右侧对象的列中合并成一个单一的对象。当我们把 Person 表和 Pet 表连接起来时，结果对象将 Pet 表的列添加到 Person 表列的右侧。使用合并后的表，我们可以确定对象之间的关系，例如杰克是我家那个永远饿着的棕色虎斑猫。这两个对象通过键逻辑上连接，或者是一个表中的列，用于在另一个表中查找值。

![c05_09.png](img/c05_09.png)

图 5.9 连接操作通过将右侧表的列添加到左侧表的列中来合并两个数据集。

![c05_10.png](img/c05_10.png)

图 5.10 我们可以判断杰克是我的猫，因为他的所有者 ID 是一个指向我的 Person ID 的关键。

在图 5.10 中，你可以看到这两个表之间的关键关系。杰克有一个所有者 ID 为 1000，这对应于我的 Person ID 为 1000。因此，如果你想获取关于杰克的额外信息，比如他的所有者是谁，你可以使用这种关系来查找我的信息。这种关系模型是复杂结构化数据集在现实世界中存储的主要方式。由于人、地点、事物和事件通常彼此之间有一定程度的关系，这种关系模型是结构化和组织相关数据集的直观方式。让我们再次仔细看看那个合并的表。

![c05_11.eps](img/c05_11.png)

图 5.11 显示 Person 和 Pet 表之间的所有关键关系

![c05_12.png](img/c05_12.png)

图 5.12 纽约市平均月度温度

注意在图 5.11 中，莎拉·罗宾逊没有出现在合并的表中。碰巧的是，她也没有宠物。我们在这里看到的是所谓的*内连接*。这意味着只有两个对象之间有关系的记录会被放入合并的表中。没有关系的记录会被丢弃。如果合并这两个表的目的是为了更多地了解每只宠物的所有者，那么包括没有宠物的那些人就没有意义了。要执行内连接，你必须将`how=inner`作为`join`方法的参数。让我们看看这个操作的例子。

### 5.6.1 连接两个 DataFrame

返回到我们的纽约市停车罚单数据示例，我从美国国家海洋和大气管理局（NOAA）收集了一些纽约市的平均月度温度数据，并将这些数据以及代码笔记本一起包含在内。由于我们已经按月份/年份对停车罚单数据进行了索引，因此让我们添加在罚单发放月份的平均月度温度。也许我们会看到停车罚单在温暖的月份发生的趋势，因为那时停车执法可以上街。图 5.12 显示了温度数据的一个样本。

由于平均温度数据和停车罚单数据按相同的值（月份/年份的字符串表示）索引，这两个数据集是索引对齐的，因此将它们连接起来将是一个相当快速的操作！下一个列表显示了这看起来是什么样子。

列表 5.31 将纽约市停车罚单数据与 NOAA 天气数据合并

```
import pandas as pd
nyc_temps = pd.read_csv('nyc-temp-data.csv')
nyc_temps_indexed = nyc_temps.set_index(nyc_temps.monthYear.astype(str))

nyc_data_with_temps = nyc_data_new_index.join(nyc_temps_indexed, how='inner')    ①  

with ProgressBar():
    display(nyc_data_with_temps.head(15)) 
```

在 列表 5.31 中，我们首先使用 Pandas 读取其他数据集。我选择使用 Pandas 读取此文件，因为它非常小（只有几 KB）。还值得演示 Pandas DataFrame 可以与 Dask DataFrame 连接。当然，Dask DataFrame 也可以以完全相同的方式与其他 Dask DataFrame 连接，因此您在这里有一定的灵活性。接下来，我将 `nyc_temps` DataFrame 的索引设置为使其与 Dask DataFrame 索引对齐。最后，我们在 `nyc_data_new_index` DataFrame 上调用 join 方法，并将温度 DataFrame 作为第一个参数传入。我们还指定 `how=inner` 来表示这是一个内连接。图 5.13 显示了 列表 5.31 的输出。

![c05_13.png](img/c05_13.png)

图 5.13 列表 5.31 的输出

如您所见，Temp 列被添加到原始 DataFrame 的右侧。当我们进入下一章时，我们将关注这一点。因为天气数据覆盖了整个停车罚单数据的时段，我们在连接过程中没有丢失任何行。而且，因为 DataFrame 是索引对齐的，所以这是一个非常快速的操作。虽然可以连接索引不对齐的 DataFrame，但这可能会对性能产生严重影响，因此在本书中不值得详细讨论。我强烈建议不要这样做。

如果您不想丢弃无关的记录，那么您将想要执行一个 *外连接*。

![c05_14.png](img/c05_14.png)

图 5.14 外连接的结果保留了没有任何关系的记录。

在 图 5.14 中，您可以看到，由于外连接，有主人的宠物仍然保持连接，但现在 Sarah 出现在我们的连接表中。这是因为外连接不会丢弃无关记录。相反，来自无关表的列将包含缺失值。您可以在 图 5.14 中看到，由于 Sarah 没有任何宠物，关于她的宠物信息是 NULL，这代表缺失/未知数据。Dask 的默认行为是执行外连接，所以除非您明确指定，否则连接两个表将产生类似的结果。

### 5.6.2 连接两个 DataFrame

将数据集组合的另一种方式是沿着行轴。在关系型数据库管理系统（RDBMS）中，这被称为并操作，但在 Dask 中被称为 *连接* DataFrame。

图 5.15 展示了拼接 Person 和 More People 表的结果。与通过增加列数来添加更多数据的不同，你可以看到拼接是通过增加行数来添加更多数据的。在两个表中具有相同列名的列是对齐的，并且行被合并。你还可以看到当两个表没有完全相同的列时会发生什么。在这种情况下，Favorite Food 列在两个表中没有重叠，所以来自 Person 表的人的 Favorite Food 值被分配了一个缺失值。让我们看看在 Dask 中这看起来像什么。

![c05_15.eps](img/c05_15.png)

图 5.15 拼接 Person 和 More People 表的结果

列表 5.32 拼接两个 DataFrame

```
fy16 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2016.csv', dtype=dtypes, usecols=dtypes.keys())
fy17 = dd.read_csv('nyc-parking-tickets/Parking_Violations_Issued_-_Fiscal_Year_2017.csv', dtype=dtypes, usecols=dtypes.keys())

fy1617 = fy16.append(fy17)

with ProgressBar():
    print(fy16['Summons Number'].count().compute())

with ProgressBar():
    print(fy17['Summons Number'].count().compute())

with ProgressBar():
    print(fy1617['Summons Number'].count().compute()) 
```

在列表 5.32 中，我们暂时回到原始数据。因为我们不需要一个共同的索引，所以我们将从两个来源拼接原始数据。作为第四章中我们使用的方案构建和组合加载（使用文件路径中的*.csv）的替代方案，我们可以单独加载每个文件，并使用`append`方法将它们拼接起来。在语法上，这非常简单，`append`方法没有额外的参数。你可以看到`fy16`包含 10,626,899 行，`fy17`包含 10,803,028 行，而`fy1617`总共包含 21,429,927 行。

## 5.7 将数据写入文本文件和 Parquet 文件

现在我们已经投入了大量工作来清理数据集，这是一个保存进度的好时机。虽然不时使用`persist`方法对你的 DataFrame 是一个好的主意，以最大化性能，但其持久性只是临时的。如果你关闭笔记本服务器并结束你的 Python 会话，持久化的 DataFrame 将从内存中清除，这意味着当你准备好重新开始与数据一起工作时，你必须重新运行所有计算。

将数据从 Dask 写出相当简单，但有一个注意事项：由于 Dask 在进行计算时将数据划分为分区，其默认行为是每个分区写一个文件。如果你将数据写入分布式文件系统，或者你打算使用另一个分布式系统（如 Spark 或 Hive）来消费数据，这并不是一个问题，但如果你想要保存一个可以导入到其他数据分析工具（如 Tableau 或 Excel）的单个文件，你必须在保存之前使用`repartition`方法将所有数据折叠到一个单独的分区中。

在本节中，我们将探讨如何以你上一章学习到的两种格式写入数据：分隔符文本文件和 Parquet。

### 5.7.1 将数据写入分隔符文本文件

首先，我们将看看如何将数据写回到分隔符文本文件中。

列表 5.33 写入 CSV 文件

```
with ProgressBar():
 if not os.path.exists('nyc-final-csv'):    ①  
        os.makedirs('nyc-final-csv') 
 nyc_data_with_temps.repartition(npartitions=1).to_csv('nyc-final-csv/part*.csv')    ②   
```

列表 5.33 展示了如何将本章前几节中创建的合并数据集保存到单个 CSV 文件中。要注意的一件事是数据的文件名：`part*.csv`。通配符 `*` 将由 Dask 自动填充，表示与该文件对应的分区号。由于我们将所有数据合并到一个单独的分区中，因此只会写入一个 CSV 文件，其名称为 part0.csv。生成单个 CSV 文件可能对导出数据以在其他应用程序中使用很有用，但 Dask 是一个分布式库。从性能角度来看，保持数据拆分为多个文件，这些文件可以并行读取，更有意义。事实上，Dask 的默认行为是将每个分区保存到单独的文件中。接下来，我们将查看可以在 `to_csv` 方法中设置的几个其他重要选项，并将数据写入多个 CSV 文件。

在这两种方法中默认设置都做了一些关于输出文件形状的假设。具体来说，默认情况下，`to_csv` 方法将创建文件，这些文件

+   使用逗号（`,`）作为列分隔符

+   将缺失值（`np.nan`）保存为空字符串（`""`）

+   包含标题行

+   将索引作为列包含

+   不使用压缩

列表 5.34 写入具有自定义选项的分隔文本文件

```
with ProgressBar():
    if not os.path.exists('nyc-final-csv-compressed'):
        os.makedirs('nyc-final-csv-compressed')
    nyc_data_with_temps.to_csv(
        filename='nyc-final-csv-compressed/*', 
        compression='gzip', 
        sep='|', 
        na_rep='NULL', 
        header=False, 
        index=False) 
```

列表 5.34 展示了如何更改和自定义这些假设。这段特定的代码将 `data` DataFrame 写入 48 个文件，这些文件将使用 gzip 进行压缩，将管道（|）用作列分隔符而不是逗号，将任何缺失值作为 `NULL` 写入，并且不会写入标题行或索引列。你可以调整这些选项中的任何一项以满足你的需求。

### 5.7.2 写入 Parquet 文件

写入 Parquet 与写入分隔文本文件非常相似。关键区别在于，我们不是为单个文件名指定方案，而是将 Parquet 简单地保存到目录中。由于 Parquet 最好由分布式系统使用，因此调整分区（就像我们在保存分隔文本文件时做的那样）并不值得。Parquet 的选项集非常简单。

列表 5.35 写入 DataFrame 到 Parquet

```
with ProgressBar():
    nyc_data_with_temps.to_parquet('nyc_final', compression='snappy') 
```

列表 5.35 展示了使用 snappy 压缩编解码器在本地文件系统上写入 Parquet 数据的方法。也可以简单地通过遵循上一章中已经学到的路径机制将数据保存到 HDFS 或 S3。与非分区文本文件一样，Dask 将为每个分区写入一个 Parquet 文件。

就这样了。在本章中，我们介绍了许多数据操作技术，以及 Dask DataFrame API 的很大一部分。我希望你现在对操作 DataFrame 的能力更有信心。我们已经清理了数据，准备开始分析它。由于你已经保存了 DataFrame，你可以休息一下，喝杯咖啡，准备进入有趣的部分：数据分析！

## 摘要

+   从 DataFrame 中选择列使用方括号（[…]）表示法。您可以通过将列名列表传递到列选择器括号中来选择多个列。

+   默认情况下，`head` 方法显示 DataFrame 的前 10 行。您也可以指定要查看的行数。

+   可以使用 `drop` 方法从 DataFrame 中删除列。然而，由于 DataFrame 是不可变的，列不会被从原始 DataFrame 中删除。

+   可以使用 `dropna` 方法从 DataFrame 中删除空值。

+   使用 drop-assign-rename 模式在 DataFrame 中替换列，例如在解析或重新编码列中的值时。

+   可以使用 `apply` 方法在 DataFrame 上执行元素级转换函数。

+   支持布尔运算符（如 >, <, =）用于过滤 DataFrame。如果您的过滤条件需要多个输入值，您可以使用类似 NumPy 风格的布尔函数，如 `isin`。

+   可以使用 `merge` 方法通过关系连接两个 DataFrame。您甚至可以将 Pandas DataFrame 与 Dask DataFrame 进行合并！

+   可以使用 `append` 方法将 DataFrame 连接（合并）。

# 6

总结和分析 DataFrame

**本章内容涵盖**

+   为 Dask Series 生成描述性统计

+   使用 Dask 内置的聚合函数聚合/分组数据

+   创建您自己的自定义聚合函数

+   使用滚动窗口函数分析时间序列数据

在上一章的结尾，我们得到了一个可以开始深入分析和研究的数据集。然而，我们没有对数据中可能出现的每一个问题进行彻底搜索。实际上，数据清洗和准备过程可能需要更长的时间来完成。数据科学家中有一个常见的说法，数据清洗可能占用项目总时间的 80% 或更多。通过您在上一章中学到的技能，您已经具备了应对在野外遇到的所有最常见数据质量问题的良好基础。作为一个友好的提醒，图 6.1 展示了我们的工作流程进展——我们几乎已经到达了中点！

![c06_01.eps](img/c06_01.png)

图 6.1 使用 Python 和 Dask 进行数据科学的流程

现在，我们将把注意力转向任何数据科学项目中最喜欢的部分——探索性数据分析。探索性数据分析的目标是了解您数据的“形状”，在您的数据集中找到有趣的模式和相关性，并识别出对预测目标变量可能有用的数据集中显著关系。与上一章一样，我们将强调在 Dask 分布式范式下进行数据分析时必要的差异和特殊考虑。

## 6.1 描述性统计

在第五章末尾创建的最终数据集中，我们大约有 4100 万张停车罚单——这是一个大量的观测值！可能有趣的是知道纽约市街道上停放的车辆的平均年龄。是新车比旧车多吗？最老的非法停放的车辆有多老——我们是谈论 T 型车还是雷鸟？使用描述性统计，我们将回答以下问题：

> 使用纽约市停车罚单数据，纽约市街道上非法停放的车辆的平均年龄是多少？我们可以从车辆的年龄中推断出什么？

### 6.1.1 描述性统计是什么？

在开始编写代码之前，我们将简要概述如何理解我们数据的形状。这通常由七个用于描述它的数学属性定义：

+   最小的值（也称为*最小值*）

+   最大的值（也称为*最大值*）

+   所有数据点的平均值（也称为*均值*）

+   最小值和最大值之间的中点（也称为*中位数*）

+   数据从平均值（也称为*标准差*）的偏差程度

+   最常出现的观测值（也称为*众数*）

+   数据点在中心点的左右两侧的平衡程度（也称为*偏度*）

你无疑之前听说过这些术语中的一些，因为这些概念通常作为任何基础统计学课程的基石来教授。这些*描述性统计*虽然简单，但是非常强大的描述各种数据的方式，并告诉我们关于我们数据的重要信息。作为一个复习，这里有一个描述性统计的视觉指南。

![c06_02.eps](img/c06_02.png)

图 6.2 描述性统计的视觉指南

图 6.2 展示了一个假设变量的直方图，其中进行了 100,000 次观测。观测到的值沿着 X 轴分布，相对频率（每个值被观测到的频率占所有观测值的百分比）沿着 Y 轴绘制。你可以从中得到的信息是，我们观测到了一系列的值。有时我们观测到 0 的值，有时是 5.2，有时是-3.48，以及许多介于它们之间的值。由于我们知道这个假设变量的观测值并不总是保持不变，所以我们称它为*随机分布变量*。为了应对这个变量的随机性，设定一些关于我们可能观测到的范围和最可能观测到的值的期望将是有用的。这正是描述性统计试图实现的目标！

回到图 6.2，看看最小值和最大值。正如它们的名称所暗示的，它们是所做观察范围边界点。没有观察到低于最小值（-10）的观察值，同样，也没有观察到高于最大值（10）的观察值。这告诉我们，未来观察到这个范围之外的任何观察值的可能性非常小。接下来，看看平均值。这是分布的“质心”，这意味着如果我们进行随机观察，值最有可能接近这个点。你可以看到概率是 0.16，这意味着大约 16%的时间我们可以期望观察到值为 0。但其他 80%的时间可能发生什么呢？这就是标准差发挥作用的地方。标准差越高，我们观察到远离平均值的值的可能性就越大。

![c06_03.eps](img/c06_03.png)

图 6.3 标准差的比较

你可以在图 6.3 中看到这种行为。当标准差较小时，随着你远离平均值，概率会急剧下降，这意味着远离平均值的值不太可能被观察到。相反，当标准差较大时，下降趋势会更加平滑，这表明远离平均值的值更有可能被观察到。在极端情况下，标准差为 0 表示该值是恒定的，并且不是一个随机分布的变量。如果我们观察到车辆年龄的小标准差，我们可以得出结论，许多非法停放在纽约的车辆年龄大致相同——或者说，另一种说法是，观察到的车辆年龄变化很小。如果我们观察到大的标准差，这意味着存在高度多样化的新旧车辆混合。在图 6.3 中，请注意，这两个分布都是对称的。这意味着观察到值为 1 的概率与观察到值为-1 的概率相等，依此类推。概率下降的速度不会因我们远离曲线最高点（代表最常观察到的值，或*众数*）的方向而有所不同。这种对称性（或潜在的不对称性）就是偏度所描述的。

在图 6.4 中，你可以看到偏度差异对分布形状的影响。如图 6.4 上部中央所示，当偏度为 0 时，分布是对称的。从模式向任一方向的移动都会导致概率的相同下降。这也使得这个分布的均值和模式相等。相反，当偏度为负，如图 6.4 下左所示，大于模式的值的概率下降非常陡峭，而小于模式的值的概率下降则更为平缓。这意味着小于模式的值比大于模式的值更有可能被观察到（但模式仍然是观察到的最可能值）。此外，请注意，在这种情况下，均值位于其原始值的左侧。与之前的均值为 0 不同，现在它大约在 -2.5 左右。正偏度，如图 6.4 下右所示，是负偏度的镜像。大于模式的值比小于模式的值更有可能被观察到。均值也位于 0 的右侧。用分析车辆年龄的话来说，如果我们观察到负偏度，这表明比平均年龄更多的车辆是较新的。相反，正偏度表明比平均年龄更多的车辆是较老的。通常，当偏度大于 1 或小于 -1 时，我们会确定分布是显著偏斜的，并且远离对称。

![c06_04.eps](img/c06_04.png)

![图 6.4](img/#figureanchor6.4) 偏度视觉比较

### 6.1.2 使用 Dask 计算描述性统计

现在你已经对如何理解和解释这些描述性统计有了很好的了解，让我们来看看如何使用 Dask 来计算这些值。为此，我们首先需要计算每辆车在收到传票时的年龄。数据中包含了传票日期和汽车的型号年份，因此我们将使用这些信息来创建一个派生列。和往常一样，我们将从加载上一章中产生的数据开始。

列表 6.1 加载分析数据

```
import dask.dataframe as dd
import pyarrow
from dask.diagnostics import ProgressBar

nyc_data = dd.read_parquet('nyc_final', engine='pyarrow') 
```

列表 6.1 中的所有内容都应该看起来很熟悉；我们只是导入所需的库，然后读取在第五章末生成的 Parquet 文件。由于我们之前没有查看车辆年份列以确保没有奇怪的数据，让我们先做这件事。

列表 6.2 检查车辆年份列的异常

```
with ProgressBar():
    vehicle_age_by_year = nyc_data['Vehicle Year'].value_counts().compute()
vehicle_age_by_year 

# Produces the following (abbreviated) output
0.0       8597125
2013.0    2847241
2014.0    2733114
2015.0    2423991
           ...   
2054.0         61
2058.0         58
2041.0         56
2059.0         55 
```

如列表 6.2 所示，我们的值计数显示了一些据说在公元 0 年制造的车辆以及远至未来的车辆。除非有时光旅行的可能性或其他时空连续体中的异常，否则这些很可能是错误数据。我们将过滤掉它们，以避免将这些错误数据引入我们的统计分析中。

列表 6.3 过滤掉错误数据

```
with ProgressBar():
 condition = (nyc_data['Vehicle Year'] > 0) & (nyc_data['Vehicle Year'] <= 2018)    ①  
 vehicle_age_by_year = nyc_data[condition]['Vehicle Year'].value_counts().compute().sort_index()    ②  
vehicle_age_by_year    ③  

# Produces the following abbreviated output
1970.0        775
1971.0        981
1972.0        971
...
2014.0    2733114
2015.0    2423991
2016.0    1280707
2017.0     297496
2018.0       2491
Name: Vehicle Year, dtype: int64 
```

在 列表 6.3 中，我们使用你在第五章中学到的相同布尔过滤来过滤掉在年份 0 或 2018 年之后制造的任何车辆。我选择 2018 年作为我的上限而不是 2017 年，因为汽车制造商通常领先一个车型年。由于这个数据集跨越 2017 年，因此很可能（如果不是所有的话）2018 款车型的观测值都是合法的。现在的输出看起来好多了！

现在，让我们在过滤后的数据中创建派生列。为此，我们将应用一个自定义函数，该函数从日期列中减去车辆年份列，并将结果添加到 DataFrame 中。我们将在 图 6.5 中列出的四个步骤中执行此操作。

![c06_05.eps](img/c06_05.png)

图 6.5 在罚单发行时计算每辆车的年龄

现在，我们将用代码实现这四个步骤。

列表 6.4 在罚单日期计算车辆年龄

```
nyc_data_filtered = nyc_data[condition]    ①  

def age_calculation(row):
 return int(row['Issue Date'].year - row['Vehicle Year'])    ②  

vehicle_age = nyc_data_filtered.apply(age_calculation, axis=1, meta=('Vehicle Age', 'int'))    ③  

nyc_data_vehicle_age_stg1 = nyc_data_filtered.assign(VehicleAge=vehicle_age)
nyc_data_vehicle_age_stg2 = nyc_data_vehicle_age_stg1.rename(columns={'VehicleAge':'Vehicle Age'})    ④  

nyc_data_with_vehicle_age = nyc_data_vehicle_age_stg2[nyc_data_vehicle_age_stg2['Vehicle Age'] >= 0]    ⑤   
```

列表 6.4 也应该看起来非常熟悉。在第一行，我们将过滤条件应用于我们的数据，从而去除具有无效车辆年份的观测值。接下来，我们创建年龄计算函数。这个函数将每个 DataFrame 行作为输入，从“发行日期”列中获取年份，并找出罚单发行年份与车辆制造年份之间的差异。因为 `row['Issue Date']` 代表一个 datetime 对象，我们可以通过其 `year` 属性来访问其年份值。该函数在第三行应用于 DataFrame 的每一行，返回包含每辆车年龄的 Series。提醒一下，`apply` 方法中的 `meta` 参数接受一个元组，其中第一个元素是新的 Series 的名称，第二个元素是数据类型。接下来的两行使用你在第五章中学到的 assign-rename 模式向 DataFrame 添加一个列并将其重命名为友好的名称。在最后一行，我们应用另一个过滤条件以去除任何导致无效年龄计算的行。例如，如果罚单是在 2014 年撰写的，而车辆年份被记录为 2018 年，这将导致无效的车辆年龄为 -4。

现在我们已经准备好计算描述性统计了！然而，在运行计算之前，我们应该解决一个问题。这些计算（如平均值和标准差）都需要完全扫描整个数据集，因此它们可能需要很长时间才能完成。例如，计算平均值需要将 DataFrame 中的所有值相加，然后将总和除以 DataFrame 中的行数。由于需要对日期时间列（通常日期时间操作较慢）进行对象操作，计算车辆的年龄也是相当复杂的。这是一个使用 `persist` 方法保存昂贵计算结果的内存中的好机会。然而，我们将把中间结果保存为 Parquet 文件，因为我们在后面的章节中还会使用这些数据。通过将数据保存到磁盘，你可以在以后再次访问数据时无需重新计算，而且你不需要无限期地保持 Jupyter notebook 服务器运行，直到再次需要数据。作为一个简短的提醒，我们需要传递给 `to_parquet` 方法的两个参数是文件名和我们要用来写入数据的 Parquet 库。与其他示例一样，我们将坚持使用 PyArrow。

列表 6.5 将中间结果保存到 Parquet

```
with ProgressBar():
   files = nyc_data_with_vehicle_age.to_parquet('nyc_data_vehicleAge', engine='pyarrow')

nyc_data_with_vehicle_age = dd.read_parquet('nyc_data_vehicleAge', engine='pyarrow') 
```

一旦这两行代码执行完成（在我的系统上大约花费了 45 分钟），我们就能更快速、更高效地计算描述性统计。为了方便起见，Dask 提供了内置的描述性统计函数，这样你就不必编写自己的算法。我们将回顾本节中提到的五种描述性统计：平均值、标准差、最小值、最大值和偏度。

列表 6.6 计算描述性统计

```
from dask.array import stats as dask_stats
with ProgressBar():
    mean = nyc_data_with_vehicle_age['Vehicle Age'].mean().compute()
    stdev = nyc_data_with_vehicle_age['Vehicle Age'].std().compute()
    minimum = nyc_data_with_vehicle_age['Vehicle Age'].min().compute()
    maximum = nyc_data_with_vehicle_age['Vehicle Age'].max().compute()
 skewness = float(dask_stats.skew(nyc_data_with_vehicle_age['Vehicle Age'].values).compute())    ①   
```

如你在列表 6.6 中看到的，对于平均值、标准差、最小值和最大值，你可以简单地作为车辆年龄序列的内置方法来调用它们。这个集合的例外是计算偏度。正如你可能期望的那样，没有 `skew` 方法。然而，Dask 在 `dask.array` 包中包含了许多统计测试，我们还没有探讨过（第九章将深入探讨 Dask Array 函数）。为了计算这个示例的偏度，我们必须将车辆年龄从 Dask 序列对象转换为 Dask 数组对象，因为 `dask.array` 中的偏度函数需要一个 Dask 数组作为输入。为此，我们可以简单地使用车辆年龄序列的 `values` 属性。然后我们可以将其输入到 `skew` 函数中，以计算偏度。检查我们计算的结果，我们发现列出的值在表 6.1 中。

表 6.1 车辆年龄列的描述性统计

| **统计量** | **车辆年龄** |
| --- | --- |
| 平均值 | 6.74 |
| 标准差 | 5.66 |
| 最小值 | 0 |
| 最大值 | 47 |
| 偏度 | 1.01 |

多么有趣！平均而言，被罚款的车辆大约是七年车龄。有一些全新的车辆（用 0 年的最小年龄表示），最老的车辆是 47 岁。标准差为 5.66 表明，平均而言，这个数据集中的车辆年龄与 6.74 年的平均年龄相差+/- 5.66 年。最后，数据呈正偏态，这意味着 6.74 年以下的车辆比 6.74 年以上的车辆更常见。

基于对汽车的一些基本直觉，所有这些数字都应该是有意义的。当你考虑到许多超过 12 年的车辆开始面临其可靠寿命的终结时，预计随着这些车辆更有可能发生故障和报废，道路上超过这个年龄的车辆数量将会有显著下降。鉴于新车价格昂贵且在其寿命的前几年内迅速贬值，购买三到五年车龄的二手车辆在经济上更为合理。这有助于解释平均车辆年龄为 6.74 年的现象，因为买家通过购买这个年龄段的车辆，可以面临最轻微的折旧，同时还能拥有一个可靠车辆长达五年或更长时间。同样，尽管观察到一些极老的车辆，但我们可以看出最大年龄远远高于平均值的标准差，这表明在纽约市街道上看到一辆 47 岁的车辆是非常罕见的。

### 6.1.3 使用 describe 方法进行描述性统计

如果不想为每个统计量编写代码，Dask 还为你提供了一个计算描述性统计的快捷方式。

列表 6.7 计算一系列描述性统计量

```
with ProgressBar():
 descriptive_stats = nyc_data_with_vehicle_age['Vehicle Age'].describe().compute()    ①  
descriptive_stats.round(2)    ②  

# Produces the following output
count    28777416.00
mean            6.74
std             5.66
min            0.00
25%             4.00
50%             8.00
75%            13.00
max            47.00
dtype: float64 
```

在列表 6.7 中，你可以看到`describe`方法生成了一个包含各种常见描述性统计量的 Series。你得到了非空值的计数，以及平均值、标准差、最小值和最大值。你还得到了第 25 百分位数、第 75 百分位数和中位数，这些对于理解数据的分布也很有用。使用`describe`方法的一个优点是，它实际上比分别调用四个`compute`方法来获取平均值、标准差等更有效率。这是因为当你一次性请求多个聚合函数时，Dask 可以应用一定程度的代码优化。

现在你已经学会了如何生成描述性统计，你可以使用这些方法来理解任何数据集中的数值变量。能够量化并描述变量的随机行为是一个良好的开端，但探索性数据分析的另一个重要角度是理解那些感知到的随机性是否可以真正解释。为此，我们需要查看我们数据集中变量之间的关系。这是我们探索性数据分析的第二个目标：寻找有趣的模式和相关性。我们将在下一部分进行探讨。

## 6.2 内置聚合函数

你可能还记得在第五章中，我们将一些温度数据与纽约市停车违章数据集相结合，为此，我们创建了一个包含每个传票签发月份和年份的列。让我们使用这些数据来回答以下问题：

> 使用纽约市停车违章数据，每个月签发了多少停车传票？平均温度与签发传票的数量是否相关？

### 6.2.1 什么是相关性？

当我们谈论数据中的模式和关系时，我们通常更具体地谈论两个变量的**相关性**。相关性量化了变量相对于彼此的移动情况。它可以帮助我们回答像“当天气变暖时，签发的传票数量是否更高，而在天气变冷时是否更低？”这样的问题。这可能是有趣的：也许纽约市停车管理局在恶劣天气时不会派出那么多官员巡逻。相关性将告诉我们温度和签发传票数量之间关系的强度和方向。

![c06_06.eps](img/c06_06.png)

图 6.6 相关性的视觉指南

图 6.6 展示了我们所说的关系的强度和方向。散点图 A 展示了正相关：当 X 轴上的变量增加（向右移动）时，Y 轴上的变量也倾向于增加（向上移动）。这是一个正相关——当一个变量增加时，另一个变量也增加。这也是一个*强*相关，因为点都相对接近红线。一个非常明确的模式很容易被发现。散点图 B 展示了不相关的变量。当 X 变量增加时，Y 的值有时增加，有时减少，有时保持不变。在这里我们没有发现可辨别的模式，因此这些数据是不相关的。最后，散点图 C 展示了强烈的负相关。当 X 变量增加时，Y 变量减少。用我们想要研究的引用与温度之间的相关性来表述，如果两者呈正相关，这意味着我们通常会在较暖的月份观察到更多的引用发布，而在较冷的月份发布的引用较少。如果两者呈负相关，我们会观察到相反的情况：在较冷的月份发布更多引用，而在较暖的月份发布较少引用。如果两者不相关，那么我们不会看到任何可辨别的模式。有时我们会看到在温暖的月份有大量的引用，而有时在外界很热的时候看到很少的引用发布。我们也会有时看到在寒冷的月份有大量的引用发布，而有时在寒冷的月份发布的引用很少。

### 6.2.2 使用 Dask DataFrames 计算相关性

现在我们来看看如何在 Dask 中执行这些计算。如前所述，我们首先需要计算每个月份的引用数量。在这样做之前，我们将创建一个自定义排序函数来帮助按时间顺序显示结果。因为我们创建的第五章中的月份-年份列是字符串，仅按该列排序不会按时间顺序返回结果。为了解决这个问题，我们的自定义排序函数将按正确的顺序将一个连续的整数映射到每个月份，并在删除之前按数字列对数据进行排序。

列表 6.8 对月份-年份列的定制排序

```
import pandas as pd

years = ['2014', '2015', '2016', '2017']
months = ['01','02','03','04','05','06','07','08','09','10','11','12']    ①  
years_months = [year + month for year in years for month in months]    ②  

sort_order = pd.Series(range(len(years_months)), index=years_months, name='custom_sort')    ③  

def sort_by_months(dataframe, order):    ④  
    return dataframe.join(order).sort_values('custom_sort').drop('custom_sort', axis=1) 
```

列表 6.8 中包含了很多内容。让我们逐行分析它。首先，我们将为 2014 年至 2017 年的所有月份构建一个月份-年份值列表。为此，我们构建了两个列表，一个包含月份，另一个包含年份。在第 5 行，我们使用列表推导来计算 `months` 列表和 `years` 列表的笛卡尔积。这将创建月份和年份的每一种可能的组合。由于我们设置列表推导的方式，月份-年份值的列表将按照正确的时序顺序排列。接下来，我们将列表转换为 Pandas Series。我们使用月份-年份值作为索引，以便将其与其他具有相同索引的 DataFrames 连接，并使用 `range` 函数创建一个连续的整数值，以便正确排序连接的数据。最后，我们定义了一个名为 `sortByMonths` 的快速函数，它将接受任何索引对齐的 DataFrame 作为输入，将其排序映射连接到它，使用我们为每个月份-年份映射的整数值按时间顺序排序，并删除数字列。这将导致一个按月份-年份时间顺序排序的 DataFrame。

#### 在 Dask 中使用聚合函数

现在我们已经详细阐述了排序逻辑，让我们看看如何按月份和年份计算引用次数。为此，我们将使用一个聚合函数。根据其名称，聚合函数会将原始数据组合（或聚合）成某种分组，并对该组应用一个函数。如果您在 SQL 中使用过 `GROUP BY` 语句，您可能已经熟悉了聚合函数。Dask 中提供了许多相同的函数：计数、求和、查找最小/最大值等，按组进行。实际上，我们在上一节中用于描述性统计的操作（`min`、`max`、`mean` 等）在技术上也是聚合函数！唯一的区别是我们将这些函数应用于整个未分组的数据集。例如，我们查看整体车辆的平均年龄——但我们也可以按车辆类型或车牌州查看平均车辆年龄。同样，我们可以使用 `count` 函数来计算整个数据集中发出的所有引用次数，或者我们可以按某种分组（如月份-年份）进行计数。不出所料，定义聚合函数分组的函数是 `groupby`。从代码的角度来看，它的使用非常简单和简洁，但了解幕后发生的事情很重要。当您使用定义的分组调用聚合函数时，会发生一个称为拆分-应用-组合的算法。让我们看看它是如何工作的。

![c06_07.eps](img/c06_07.png)

图 6.7 聚合函数的拆分-应用-组合算法示例

为了简单起见，我们在图 6.7 顶部表格中有四行数据，展示了宠物及其所有者 ID 的列表。如果我们想统计每个所有者拥有的宠物数量，我们将按所有者 ID 进行分组，并对每个组应用`count`函数。在后台发生的情况是原始表被*分割*成分区，其中每个分区只包含单个所有者拥有的宠物。原始表被分割成三个分区。接下来，我们对每个分区应用聚合函数。`count`函数将简单地找出每个分区中有多少行。我们得到了左分区 1 个计数，中间分区 2 个计数，右分区 1 个计数。为了重新组装结果，我们需要将每个分区的结果*合并*起来。在这里，每个分区的结果简单地连接起来生成最终输出。

根据你到目前为止关于洗牌性能和分区所学的知识，你可能想知道这些分割-应用-合并操作可以有多高效。由于我们必须将数据分割成具有唯一分区的分组列，如果你没有选择也用作分区列的分组列，那么你正确地担心这个操作将导致大量的洗牌。如果你在存储为压缩 Parquet 格式的数据上工作，这些操作可以稍微高效一些，但最终，最佳实践是只按用于分区数据的列进行分组。幸运的是，我们已经保存了按月-年分区的准备好的纽约市停车罚单数据，所以使用该列进行分组应该相当快！

列表 6.9 按月-年统计引用次数

```
with ProgressBar():
 nyc_data_by_month = nyc_data.groupby('monthYear')    ①  
 citations_per_month = nyc_data_by_month['Summons Number'].count().compute()    ②  
sort_by_months(citations_per_month.to_frame(), sort_order)    ③   
```

在列表 6.9 中，我们使用`groupby`方法定义我们想要按其分组数据的列。接下来，我们选择一个列应用我们的`count`函数并计算它。使用`count`函数时，通常不需要指定哪个列。只需注意，Dask 的`count`函数将只计算非空值，所以如果你对一个包含空值的列应用计数，你将不会得到真正的行数。如果你没有指定列，你将得到一个对每个列都有计数的 DataFrame，这并不是我们想要的。最后，我们将`citationsPerMonth`结果（一个 Pandas Series）转换为 DataFrame，使用`to_frame`方法，并对其应用我们的自定义排序函数。简化的输出可以在图 6.8 中看到。

![c06_08.png](img/c06_08.png)

图 6.8 按月-年引用的简略计数

如果你运行代码并查看完整输出，你会注意到 2017 年 6 月之后的引用次数远低于之前的月份。在撰写本文时，这个数据集 2017 年的数据并不完整。在下面的代码中，我们将从我们的相关性计算中过滤掉它；否则，它可能会对我们的结果产生负面影响。我们还需要将平均月温度返回到我们的结果 DataFrame 中，因为我们想将引用次数与平均温度进行比较。

列表 6.10 计算引用次数与温度的相关性

```
with ProgressBar():
 condition = ~nyc_data['monthYear'].isin(['201707','201708','201709','201710','201711','201712'])    ①  
 nyc_data_filtered = nyc_data[condition]    ②  
 citations_and_temps = nyc_data_filtered.groupby('monthYear').agg({'Summons Number': 'count', 'Temp': 'mean'})    ③  
 correlation_matrix = citations_and_temps.corr().compute()    ④  
correlation_matrix    ⑤   
```

列表 6.10 展示了如何计算温度和引用次数之间的相关性。首先，我们构建过滤条件以去除缺失数据的月份。为此，我们将我们不想要的月份列表传递给`isin`方法。这个布尔表达式通常会过滤数据，使我们*仅*获取包含在`isin`列表中的行。然而，由于我们在表达式中加上了否定运算符（`~`），这个过滤器将返回所有不包含在`isin`列表中的月份。在构建表达式后，我们以同样的方式将其应用于数据，就像你现在已经看到很多次的那样。

在第 3 行，我们按照之前的做法，通过`monthYear`对数据进行分组，但这次我们将对分组后的数据使用`agg`方法。`agg`方法允许你一次性对相同的数据分组应用多个聚合操作。要使用它，你只需传入一个包含键对应列名和值对应聚合函数名称的字典。在这里，我们正在将`count`函数应用于`Summons Number`列，将`mean`函数应用于`Temp`列。

你可能想知道为什么我们在`Temp`列上应用`mean`函数，而`Temp`列已经包含了该月的平均温度。这是因为我们在每个原始记录上标记了温度，但在我们的结果中，我们只想为每个月提供一个温度值。由于一系列常数数的平均值只是常数本身，我们使用`mean`只是简单地通过平均温度传递给结果。

最后，我们使用 `corr` 方法计算变量之间的相关性。相关矩阵的输出可以在图 6.9 中看到。它显示计数和温度之间的相关性为 0.14051。这表明存在正相关，因为相关系数是正的，而且它是一个 *弱* 相关，因为相关系数小于 0.5。我们可以解释这意味着在平均温度较高的月份，通常比平均温度较低的月份发出更多的罚单。然而，弱相关性表明，大量的变化仍然不能被这两个变量很好地解释。换句话说，如果我们观察到两个平均温度完全相同的不同月份，它们很可能仍然会有非常不同的罚单数量。这意味着数据集中可能还有其他变量，我们可以使用这些变量来进一步解释一些这种变化。

![c06_09.png](img/c06_09.png)

图 6.9 计数和温度的相关矩阵

## 6.3 自定义聚合函数

虽然相关性有助于理解两个连续数值变量之间的关系，但你可能还会遇到你想要分析的分类变量。例如，在第一部分中，我们研究了发出罚单时车辆的平均年龄，发现平均车辆年龄为 6.74 年。但所有类型的车辆都一样吗？让我们通过回答以下问题来为这项分析增加另一个维度：

在纽约市停车罚单数据中，私人拥有车辆的平均年龄是否与商业拥有车辆的相同？

### 6.3.1 使用 t 检验测试分类变量

为了回答这个问题，我们将查看数据集中的两个不同变量：平均车辆年龄和车辆类型。尽管我们对如何随着关注点的改变从一种车型转移到另一种车型时平均年龄的变化感兴趣，但相关性在这里并不适用。相关性只能用来描述两个连续变量相对于彼此“移动”的方式。车辆类型不是一个连续变量——它要么是 PAS（私人拥有乘客车辆），要么是 COM（商业拥有车辆）。说随着车辆类型的增加或减少，平均年龄也会增加或减少是很奇怪的。我们可能简单地通过按车辆类型分组数据并计算平均值来回答这个问题，但这会带来它自己的问题：如果平均值不同，你怎么能确定这种差异不是仅仅由于随机机会造成的呢？我们可以转向另一种统计检验，称为双样本 t 检验，以帮助回答这个问题。

#### 统计假设检验 101

双样本 t 检验属于统计假设检验这一类统计检验。统计假设检验有助于回答关于数据某些方面的预定义假设。在每一次统计假设检验中，我们首先对数据进行一个声明。这个声明，被称为**零假设**，默认被认为是真实陈述。检验试图提供足够的证据来反驳这一点。如果证据足够有说服力，你可能会拒绝零假设作为真实陈述。这通过一个概率来衡量，即证据的重要性是否由随机机会引起。如果这个概率，称为**p 值**，足够低，那么反对零假设的证据就足够强，可以予以拒绝。图 6.10 展示了一个表示假设检验决策过程的流程图。

![c06_10.eps](img/c06_10.png)

图 6.10 统计假设检验的过程

双样本 t 检验的零假设是“两个类别之间不存在均值差异。”该检验旨在确定是否存在足够的证据来拒绝这一陈述。如果我们找到足够的证据来拒绝零假设，我们就可以自信地说，基于车辆类型，平均车辆年龄很可能存在差异。否则，我们可以认为这两种类型的车辆在平均年龄上并没有真正的差异。

#### 统计假设检验的假设

与许多统计假设检验一样，双样本 t 检验通常对我们将要测试的潜在数据做出一些假设。这些假设取决于我们将使用哪种双样本 t 检验。两种最常见的双样本 t 检验是 Student 的 t 检验和 Welch 的 t 检验，分别以开发每种方法的统计学家命名（尽管“Student”实际上是统计学家、Guinness 酿酒厂员工威廉·塞利·高塞特采用的化名）。

Student 的 T-Test 的一个重要假设是每个被测试组的方差相等。方差，就像标准差一样，与观测值从平均值偏离的程度有关。方差越高，典型的观测值往往离平均值越远，方差越小，典型的观测值往往离平均值越近。这也意味着方差较大的分布有更高的概率包含接近分布最小/最大点的观测值。想想这在车辆年龄的背景下意味着什么：如果我们考虑我们的两组，私有车辆和商用车辆，并且它们都有相同的平均车辆年龄，但商用车辆的方差要高得多，这意味着我们更有可能遇到比私有车辆更新和更旧的商用车辆。这可能只是我们运气好，尽管商用车辆的典型年龄差异很大，但商用车辆的平均值在我们的样本中与私有车辆的平均值相同。如果我们使用 Student 的 T-Test 来比较具有非常不同方差的组之间的均值，我们计算出的值将帮助我们决定是否拒绝或未能拒绝零假设，这个值将变得不可靠。这意味着我们更有可能计算出会导致我们错误地拒绝零假设的值，从而得出错误的结论。

对于组方差不同的情况，我们可以使用 Welch 的 T-Test。Welch 的 T-Test 的公式略有不同，有助于我们避免得出错误的结论。因此，在我们决定使用 Welch 的 T-Test 还是 Student 的 T-Test 来回答我们的问题之前，我们应该检查私有车辆和商用车辆的方差是否相同。幸运的是，统计假设检验可以帮助我们检查这一点——我们只需要选择正确的一个！

### 6.3.2 使用自定义聚合实现布朗-福斯泰测试

帮助我们检查方差相等的测试系列也附带一些假设。如果数据是正态分布的，即对称且大致呈“钟形”，我们可以使用称为 Bartlett 方差相等的测试。然而，在第 6.1 节中我们发现车辆年龄的偏度为 1.012，这意味着它不是对称分布的，因此我们不能使用 Bartlett 测试，否则有得出错误结论的风险。一个没有这种假设的良好替代测试称为布朗-福斯泰方差相等的测试。由于我们无法可靠地使用 Bartlett 测试来处理这些数据，我们将使用布朗-福斯泰测试来帮助我们决定是否使用 Student 的 T-Test 或 Welch 的 T-Test。从开始到结束的整个测试过程可以在图 6.11 中看到。

![c06_11.eps](img/c06_11.png)

图 6.11 我们将使用的过程来确定平均车辆年龄是否与车辆类型有任何关系

首先，我们将开始声明零假设和备择假设。布朗-福斯泰测试的零假设是各组方差相等。备择假设是各组方差不相等。这个测试将帮助我们决定是否有足够的证据来说明组方差不同，在这种情况下，我们需要使用 Welch 的 T 检验，或者如果没有足够的证据，我们将使用 Student 的 T 检验。

![c06_12.png](img/c06_12.png)

图 6.12 布朗-福斯泰方差齐性检验

图 6.12 展示了布朗-福斯泰方程。虽然它看起来可能很复杂，但我们将把这个方程分解成更小、更易于管理的部分；然后我们将组装最终结果。由于布朗-福斯泰测试涉及大量的分组和聚合操作，这是学习 Dask 自定义聚合函数的绝佳机会！我们将采取以下五个步骤来计算布朗-福斯泰方程：

1.  计算左侧分数。

1.  计算右侧分数的分母。

1.  计算右侧分数的分子。

1.  将右侧分数的分子除以分母来计算右侧分数的值。

1.  将左侧分数乘以右侧分数。

在第 6.1 节中，你创建了一个包含计算出的车辆年龄额外列的 Parquet 文件。我们将首先再次读取这个文件。

列表 6.11 设置车辆年龄数据集

```
nyc_data_with_vehicle_age = dd.read_parquet('nyc_data_vehicleAge', engine='pyarrow')

nyc_data_filtered = nyc_data_with_vehicle_age[nyc_data_with_vehicle_age ['Plate Type'].isin(['PAS','COM'])]    ①   
```

我们想要过滤数据，只包含带有 PAS 型车牌或 COM 型车牌的车辆的原因是，我们之前将该列重新编码，以包含既不是 PAS 型也不是 COM 型的其他车辆。双样本 t 检验只能用于测试两组之间的均值差异，因此我们在继续之前将过滤掉其他类别。在应用过滤器后，我们将使用你之前学过的简单聚合函数计算方程的第一部分。图 6.13 展示了我们在计算中将要做什么。

![c06_13.png](img/c06_13.png)

图 6.13 布朗-福斯泰测试的第一部分

方程的第一部分，称为“自由度”，计算起来非常简单。我们需要计算我们过滤后的数据集中引用的总数，以及我们正在测试的不同组数（对于双样本 t 检验，这应该是始终为 2 的！）。我们将保存这个值，稍后乘以另一个值以获得布朗-福斯泰测试的最终结果。

列表 6.12 计算布朗-福斯泰方程的左侧分数

```
with ProgressBar():
 N = nyc_data_filtered['Vehicle Age'].count().compute()    ①  
 p = nyc_data_filtered['Plate Type'].unique().count().compute()    ②  
brownForsytheLeft = (N - p) / (p - 1)    ③   
```

列表 6.12 中的所有内容都应该看起来很熟悉。变量 `N` 代表数据集中的观测总数，变量 `p` 代表组数。要找到 `N` 和 `p` 的值，我们只需计算观测总数，并计算唯一组数。然后我们将使用 `N` 和 `p` 的值来计算方程的左侧分数。

#### 使用分位数方法计算中位数

现在，我们将开始通过计算分母（参见 图 6.14）来处理方程的右侧分数。如您所见，我们将并行计算每个组——私家车和商用车辆——的相同值集，然后汇总结果。我们将从计算每种车辆类型的平均年龄开始。

![c06_14.eps](img/c06_14.png)

图 6.14 计算右侧分母的过程

列表 6.13 计算每种车辆类型的平均年龄

```
with ProgressBar():
 passenger_vehicles = nyc_data_filtered[nyc_data_filtered['Plate Type'] == 'PAS']    ①  
    commercial_vehicles = nyc_data_filtered[nyc_data_filtered['Plate Type'] == 'COM']

 median_PAS = passenger_vehicles['Vehicle Age'].quantile(0.5).compute()    ②  
    median_COM = commercial_vehicles['Vehicle Age'].quantile(0.5).compute() 
```

与 Pandas 和 NumPy 不同，Dask 在 DataFrame 或 Series 对象上没有显式的中位数方法。相反，您必须使用 `quantile` 方法来计算“车辆年龄”列的 0.5 分位数，这相当于第 50 个百分位数，或中位数。接下来，我们将创建一个新的列，使用这些中位数从每辆车的年龄中减去其对应组的平均年龄。对于私人拥有（PAS）车辆，我们将从每辆车的年龄中减去所有 PAS 车辆的平均年龄。同样，对于商用（COM）车辆，我们将从每辆车的年龄中减去所有 COM 车辆的平均年龄。为此，我们将定义一个函数来应用条件减法逻辑。

列表 6.14 一个用于计算绝对中位数偏差的函数

```
def absolute_deviation_from_median(row):
    if row['Plate Type'] == 'PAS':
        return abs(row['Vehicle Age'] - median_PAS)
    else:
        return abs(row['Vehicle Age'] - median_COM) 
```

列表 6.14 中的这个函数非常简单：如果一辆车是 PAS 类型，我们从车辆的年龄中减去 PAS 车辆的平均年龄。否则，我们从车辆的年龄中减去 COM 车辆的平均年龄。我们将使用这个函数与之前多次使用过的相同 `apply` 方法，这将导致一个包含车辆年龄与其对应组平均年龄之间绝对差异的列。

列表 6.15 创建一个列来计算绝对中位数差异

```
absolute_deviation = nyc_data_filtered.apply(absolute_deviation_from_median, axis=1, meta=('x', 'float32'))    ①  

nyc_data_age_type_test_stg1 = nyc_data_filtered.assign(MedianDifferences = absolute_deviation)
nyc_data_age_type_test = nyc_data_age_type_test_stg1.rename(columns={'MedianDifferences':'Median Difference'})    ②   
```

在 列表 6.15 中，`apply` 函数用于创建一个包含计算结果的新 Series；然后我们将该列分配给现有的 DataFrame 并重命名它。现在我们在计算右侧分母的过程中已经完成了一半。让我们检查一下我们的进度。图 6.15 显示了我们到目前为止的进展。

![c06_15.eps](img/c06_15.png)

图 6.15 计算布朗-福赛斯方程右侧分母的进展

好了！接下来，我们需要计算每个组的平均中位数差异。我们可以简单地使用我们之前已经看到几次的 `groupby`/`mean` 调用来完成这个操作。

列表 6.16 计算中值差异的组均值

```
with ProgressBar():
    group_means = nyc_data_age_type_test.groupby('Plate Type')['Median Difference'].mean().compute() 
```

这个计算的结果，`group_means`，是一个包含按板型分组的中值差异列均值的 Series。我们可以通过使用正常的过滤器表达式来访问任何组的均值。我们将在另一个条件函数中使用这个结果，该函数将每个中值差异金额减去观测值的对应板型。这将导致数据集中每个观测值的组均值方差。

列表 6.17 计算组均值方差

```
def group_mean_variance(row):    ①  
    if row['Plate Type'] == 'PAS':
        return (row['Median Difference'] – group_means['PAS'])**2
    else:
        return (row['Median Difference'] – group_means['COM'])**2

group_mean_variances = nyc_data_age_type_test.apply(group_mean_variance, axis=1, meta=('x', 'float32'))    ②  

nyc_data_age_type_test_gmv_stg1 = nyc_data_age_type_test.assign(GroupMeanVariances = groupMeanVariances)
nyc_data_age_type_test_gmv = nyc_data_age_type_test_gmv_stg1.rename(columns={'GroupMeanVariances':'Group Mean Variance'})    ③   
```

最后，为了完成布朗-福塞方程右侧分母的计算，我们只需要将组均值方差列求和。我们可以通过简单的调用 `sum` 方法来完成这个操作。

列表 6.18 完成计算右侧分母

```
with ProgressBar():
    brown_forsythe_right_denominator = nyc_data_age_type_test_gmv['Group Mean Variance'].sum().compute() 
```

现在我们已经完成了分母的计算，接下来我们将计算分子。为此，我们将遵循图 6.16 中概述的过程。

![c06_16.png](img/c06_16.png)

图 6.16 计算布朗-福塞方程正确分子的过程

我们将首先计算中值差异列的*总体均值*。总体均值是“没有分组的列的均值”的另一种说法。这与*组均值*相反，正如你可能猜到的，组均值是组的均值——例如，PAS 车辆的平均车辆年龄是一个组均值，所有车辆的平均车辆年龄是一个总体均值。

列表 6.19 计算中值差异列的总体均值

```
with ProgressBar():
    grand_mean = nyc_data_ageTypeTest['Median Difference'].mean().compute() 
```

#### 创建自定义聚合对象

现在我们已经计算出了总体均值，接下来我们将使用自定义聚合来处理过程中的下三个步骤。正如你在图 6.16 中可以看到的，我们需要每个组中的组均值和观测值的数量。而不是分别计算它们，我们可以利用 Dask DataFrame API 中的聚合对象来在相同的计算中获取这两个值。让我们看看这会是什么样子。

列表 6.20 用于计算正确分子的自定义聚合

```
brown_forsythe_aggregation = dd.Aggregation(
 'Brown_Forsythe',    ①  
 lambda chunk: (chunk.count(), chunk.sum()),    ②  
 lambda chunk_count, chunk_sum: (chunk_count.sum(), chunk_sum.sum()),    ③  
 lambda group_count, group_sum: group_count * (((group_sum / group_count) - grand_mean)**2)    ④  
) 
```

现在事情开始变得有趣了！在列表 6.20 中，我们看到一个自定义聚合函数的例子。到目前为止，我们一直依赖于 Dask 的内置聚合函数，如 `sum`、`count`、`mean` 等，来执行聚合计算。但是，如果你需要执行一个更复杂的计算，并且这个计算需要在分组上执行，那么定义你自己的聚合函数是必要的。

Dask 定义自定义聚合函数的设施是在 `dask.dataframe` 包中找到的 `Aggregation` 类。它有三个最小参数，以及一个可选的第四个参数：

+   聚合的内部名称

+   一个应用于每个分区的函数

+   一个用于聚合每个分区结果的函数

+   （可选）一个在输出之前对聚合值执行最终转换的函数

第一个参数仅仅是聚合的一个内部名称。第二个参数接受一个函数（这可以是一个定义好的函数或匿名 lambda 函数），并将其应用于每个分区。这被称为*块步骤*。在列表 6.20 中，我们计算了每个块中的观测数量以及每个块值的总和，并返回一个包含这些计算值的元组。接下来，Dask 将收集每个块步骤的结果，并将定义在第三个参数中的函数应用于收集到的块结果。这被称为*聚合步骤*。在列表 6.20 中，我们计算了每个块的总和，从而得到了整个 DataFrame 中观测数量的总和以及整个 DataFrame 中车辆年龄的总和。但我们还没有完成这个计算。第四个也是最后的参数被称为*最终化步骤*，它在我们将数据返回给用户之前给我们最后一次转换数据的机会。在列表 6.20 中，我们取聚合的总和并除以聚合的计数以得到组均值，从总体均值中减去它，然后平方差值并乘以计数。这将得到我们想要求和以得到右边分子最终值的那些结果。现在我们已经定义了聚合，让我们将其应用于数据以计算值。

列表 6.21 使用自定义聚合函数

```
with ProgressBar():
    group_variances = nyc_data_age_type_test.groupby('Plate Type').agg({'Median Differences': brown_forsythe_aggregation}).compute() 
```

正如你在列表 6.21 中看到的，使用自定义聚合函数与使用任何内置聚合函数非常相似。你可以使用之前学到的`agg`方法将自定义聚合函数映射到 DataFrame 的列上，你也可以使用`groupby`方法来使用它们。在这里，我们使用我们定义的自定义聚合函数来计算每个板型的组方差。为了得到分子最终值，我们最后需要做的就是求和组方差。由于我们的自定义聚合函数产生一个 Series 对象，我们可以简单地使用之前多次见过的`sum`方法来操作它。

列表 6.22 完成右边分子的计算

```
brown_forsythe_right_numerator = group_variances.sum()[0] 
```

太好了！我们现在已经拥有了完成布朗-福赛斯方程计算的各个部分。我们只需要将右边的分子除以右边的分母，然后乘以我们首先计算出的左边分数。这将得到一个称为*F 统计量*的结果。F 统计量将帮助我们得出是否拒绝零假设的结论。现在让我们来计算一下。

列表 6.23 计算 F 统计量

```
F_statistic = brown_forsythe_left * (brown_forsythe_right_numerator / brown_forsythe_right_denominator) 
```

#### 解读布朗-福赛斯检验的结果

由于我们已经完成了所有艰苦的工作，计算 F 统计量非常简单直接。如果一切顺利，你应该收到一个 F 统计量值为 27644.7165804。然而，我们还没有完成。这个数字是好是坏？仅凭这个统计量本身并不容易解释。为了我们对我们的发现得出结论，并决定是否拒绝或未能拒绝零假设，我们必须将这个值与测试潜在分布的 *临界值* 进行比较。临界值提供了一个阈值，帮助我们解释测试统计量的意义。如果测试统计量大于临界值，我们可以拒绝零假设。否则，我们未能拒绝零假设。由于布朗-福斯伊特测试产生一个 F 统计量，我们必须使用 *F 分布**来找到临界值。为了从 F 分布中找到临界值，我们需要三个参数：数据自由度的两个度量以及我们希望使用的置信水平。*

*布朗-福斯伊特测试的自由度简单来说就是我们要测试的组数减一，以及总观测数减去我们要测试的组数。这应该看起来很熟悉——这些是我们之前计算左分数的两个部分。我们可以重用我们保存到变量 `N` 和 `p` 中的值来找到临界值。*

置信水平可以是 0 到 1 之间的任何值，你可以自由选择。它本质上代表了一个概率，即测试的结果将导致正确的结论。值越高，测试的结果就越严格、越稳健。例如，如果我们选择置信水平为 0.95，那么测试错误地表示你应该拒绝零假设的可能性只有大约 5%。你可能之前听说过 *p 值**；这实际上是置信水平的倒数。科学研究中普遍接受的 p 值是 0.05，因此为了保持一致，我们在这里将使用置信水平 0.95。为了计算 F 临界值，我们将使用 SciPy 中的 F 分布。*

*列表 6.24 计算 F 临界值

```
import scipy.stats as stats
alpha = 0.05
df1 = p - 1
df2 = N - p
F_critical = stats.f.ppf(q=1-alpha, dfn=df1, dfd=df2) 
```

列表 6.24 展示了如何计算测试的 F 临界值。`stats.f` 类包含 F 分布的实现，而 `ppf` 方法计算具有自由度 `dfn` 和 `dfd` 的 F 分布在点 `q` 的值。正如你所见，点 `q` 简单来说就是我们所选择的置信度值，而 `dfn` 和 `dfd` 使用我们在本节开头计算的两个变量。这个计算应该得到一个 F 临界值为 3.8414591786。最后，我们可以报告我们的发现并得出结论。下一个列表将打印出一个总结我们的发现并突出我们用来得出结论的相关数字的漂亮声明。

列表 6.25 报告布朗-福斯伊特测试的发现

```
print("Using the Brown-Forsythe Test for Equal Variance")
print("The Null Hypothesis states: the variance is constant among groups")
print("The Alternative Hypothesis states: the variance is not constant among groups")
print("At a confidence level of " + str(alpha) + ", the F statistic was " + str(F_statistic) + " and the F critical value was " + str(F_critical) + ".")
if F_statistic > F_critical:
    print("We can reject the null hypothesis. Set equal_var to False.")
else:
    print("We fail to reject the null hypothesis. Set equal_var to True.") 
```

在这个特定情况下，我们被告知拒绝零假设，因为 F 统计量大于 F 临界值。因此，当我们运行双样本 t 检验来回答我们的原始问题时，我们不应该假设不同类型的车辆具有相同的方差。现在我们终于可以运行适当的 t 检验，看看在纽约市收到停车罚单的车辆的平均年龄是否根据车辆类型有显著差异！在我们继续之前，让我们回顾一下我们是从哪里来的以及我们接下来要做什么。

![c06_17.eps](img/c06_17.png)

图 6.17 我们已经拒绝了 Brown-Forsythe 测试的零假设，所以接下来我们将运行 Welch 的 T-Test。

如您在图 6.17 中看到的，现在我们已经拒绝了 Brown-Forsythe 测试的零假设，我们将想要在数据上运行 Welch 的 T-Test 来回答我们的原始问题：“私有车辆的平均年龄是否与商用车辆的平均年龄相同？” 我们还面临一个重要的决定：虽然 Dask 确实内置了一些统计假设检验（包括双样本 t 检验），但您可能还记得在第一章中提到，当您处理的数据可以舒适地适应内存时，从 Dask 中提取数据并在内存中处理它可能更快。然而，我们将在第九章中更详细地探讨 Dask Array 库中的统计函数。对于双样本 t 检验，我们只需要两个一维数值数组：一个包含 PAS 类型车辆年龄的所有观测值，另一个包含 COM 类型车辆年龄的所有观测值。一些快速的“纸背”数学表明我们预计将有大约 4,000,000,000 个 64 位浮点数，这相当于大约 300 MB 的内存数据。这应该很容易适应内存，因此我们将选择收集数组并在本地执行我们的 t 检验计算。

列表 6.26 收集值数组

```
with ProgressBar():
    pas = passengerVehicles['Vehicle Age'].values.compute()
    com = commercialVehicles['Vehicle Age'].values.compute() 
```

如您在列表 6.26 中看到的，在本地收集值非常简单。Dask Series 的 `values` 属性将暴露底层的 Dask Array，对 Dask Array 调用 compute 将返回包含结果的 NumPy 数组。

现在我们已经将数据本地化到 NumPy 数组中，我们可以运行 t 检验。

列表 6.27 运行双样本 t 检验

```
stats.ttest_ind(pas, com, equal_var=False)

# Provides the following output:
# Ttest_indResult(statistic=-282.4101373587319, pvalue=0.0) 
```

非常简单——SciPy 在这里为我们做了所有繁重的工作。注意，在列表 6.27 中，我们将`equal_var`参数设置为 False。这样 SciPy 就知道我们已经进行了一个方差相等的测试，并发现组方差不相等。以这种方式设置参数后，SciPy 将运行 Welch 的 T-Test 而不是 Student 的 T-Test，避免了在本节之前学到的潜在问题。SciPy 还使我们更容易解释结果，因为它不仅计算了测试统计量，还计算了 p 值。对于 p 值，我们希望它小于我们选择的置信水平减一。所以如果我们再次选择置信水平为 0.95，我们正在寻找小于 0.05 的 p 值来拒绝零假设。作为提醒，t 检验的零假设是各组均值相等。由于我们看到这个测试的 p 值小于 0.05，我们可以拒绝零假设，并得出结论，有足够的证据表明根据车牌类型，平均车辆年龄是不同的。

| **零假设** | **条件** | **p 值** | **拒绝？** | **结论** |
| --- | --- | --- | --- | --- |
| PAS 和 COM 车辆的平均年龄相同。 | p < 0.05 | 0.0 | 是 | PAS 和 COM 车辆*并不*有相同的平均年龄。 |

现在我们已经一起走过了这个例子，我希望你对自己的自定义聚合函数在 Dask 中的使用有了更好的理解，并且在过程中也练习了其他常见的 Dask 操作。我还希望，你开始欣赏 Dask 在实现自定义算法时所能提供的强大功能、简洁性和灵活性。我们能够用相当少的代码实现一个相当复杂的统计计算，甚至不需要深入框架的低级内部结构来完成我们需要做的事情！真是太棒了。

## 6.4 滚动（窗口）函数

我们将用比上一节稍微简单一点的内容来结束本章关于总结和分析 DataFrame 的内容，但对于许多分析类别来说同样重要。在数据分析中不讨论滚动函数是不完整的。如果你使用过 SQL，你可能熟悉窗口函数——滚动函数只是 Dask 中对窗口函数的称呼。

如果你不太熟悉窗口的概念，它允许你定义跨越一组连续数据集的计算，这些数据集包含相对于另一个值位置相关的变量。窗口最常见的应用是分析具有时间维度的数据，如日或小时。例如，如果我们正在分析在线商店的销售收入，我们可能想知道今天比昨天多卖（或少卖）了多少商品。这可以用数学表达式 *sales*[t] – *sales*[t–1] 来表示，其中下标 *t* 表示销售被测量的时间周期。由于差分方程涉及两个时间周期，我们可以说它有一个 *两期窗口*。如果我们将此计算应用于一系列销售观察结果，我们最终会得到一个转换后的序列，该序列表示每天与前一天之间的差异。因此，这个简单的方程就是一个窗口函数！当然，窗口函数可以更加复杂，也可以跨越更大的窗口。一个 50 天的简单移动平均，通常用于描述公开交易的金融资产的波动性和动量，是一个更复杂的窗口函数的例子，具有更大的窗口。在本节中，我们将使用滚动函数来回答以下问题：

随着时间的推移，发表引用的数量是否显示出任何趋势或周期性模式？

### 6.4.1 为滚动函数准备数据

Dask 中的滚动函数使用起来相当简单，但由于 Dask DataFrames 的分布式特性，需要一点智能的前瞻性才能正确使用。最重要的是，Dask 在窗口大小方面有一些限制：窗口的大小不能足够大，以至于跨越多个相邻分区。例如，如果你的数据按月份分区，你无法指定超过两个月的窗口大小（即数据关注的月份及其前后的月份）。当你考虑到这些操作可能会引起大量的数据移动时，这就有意义了。因此，你应该确保你选择的分区大小足够大，以避免这种边界问题，但请注意，更大的分区可能会开始减慢你的计算速度，尤其是在需要大量数据移动的情况下。对于每个你想解决的问题，一些常识和实验是必要的，以找到最佳平衡。数据还应进行索引对齐，以确保其按正确顺序排序。Dask 使用索引来确定哪些行彼此相邻，因此确保正确的排序对于正确执行任何数据计算至关重要。现在让我们看看使用滚动函数的一个例子！

列表 6.28 为滚动函数准备数据

```
nyc_data = dd.read_parquet('nyc_final', engine='pyarrow')

with ProgressBar():
    condition = ~nyc_data['monthYear'].isin(['201707','201708','201709','201710','201711','201712'])
    nyc_data_filtered = nyc_data[condition]
    citations_by_month = nyc_data_filtered.groupby(nyc_data_filtered.index)['Summons Number'].count() 
```

首先，在列表 6.28 中，我们将准备一些数据。我们将回到纽约市停车罚单数据集，查看每月发布的罚单的移动平均值。我们想要找出的是，在平滑掉一些波动性之后，我们是否能在数据中找到任何可辨别的趋势。通过将每个月与一定数量的前几个月平均，给定月份中的个别低谷和高峰将不那么明显，这可能会揭示在原始数据中难以看到的潜在趋势。

在 6.1 节中，我们注意到我们的数据集在 2017 年 6 月之后观察值急剧下降，我们选择丢弃该月之后的任何观察值。我们在这里再次过滤掉它们。然后，我们将按月计算引用次数。

### 6.4.2 使用滚动方法应用窗口函数

使用代表每月引用次数的`citationsByMonth`对象，我们可以在计算结果之前应用滚动函数转换。

列表 6.29 计算每月引用的滚动平均值

```
with ProgressBar():
    three_month_SMA = citations_by_month.rolling(3).mean().compute() 
```

![c06_18.eps](img/c06_18.png)

图 6.18 窗口函数的简略输出

在列表 6.29 中，你可以看到内置的滚动函数是多么简单！在应用看似的聚合函数之前，我们已链式调用了一个`rolling`方法来告诉 Dask 我们想要在一个三期的滚动窗口中计算平均值。由于本例中的周期是月份，Dask 将将三个月的滚动窗口的月度引用次数平均在一起。例如，对于 2017 年 3 月，Dask 将计算 2017 年 3 月、2017 年 2 月和 2017 年 1 月的计数平均值。这意味着，默认情况下，你指定的周期数 *n* 将代表一个包括当前周期（3 月）及其之前的 *n – 1* 个周期（2 月和 1 月）的窗口。让我们看看这会对输出产生什么影响，这可以在图 6.18 中看到。

注意，前两个周期是`NaN`（缺失）值。这是因为 2014 年 2 月的计算应包括 2014 年 1 月和 2013 年 12 月，但我们的数据集没有 2013 年 12 月的数据。对于有缺失数据的时间段，Dask 不会计算部分值，而是返回一个`NaN`值来表示真实值目前未知。当使用滚动函数时，由于早期窗口中缺失值的性质，结果将始终比输入数据集少 *n – 1* 行。

如果您想在计算中包含尾随和领先期，可以通过设置滚动方法的`center`参数来实现。这将导致 Dask 计算一个窗口，该窗口包括当前值之前和之后的*n/2*个周期。例如，如果我们使用了一个三周期的中心窗口，对于 2017 年 3 月，我们的平均值将包括 2017 年 2 月、3 月和 4 月的计数——一个过去周期和一个未来周期。

列表 6.30 使用中心窗口

```
citations_by_month.rolling(3, center=True).mean().head() 
```

列表 6.30 展示了中心化，这将产生图 6.19 中所示的输出。

![c06_19.eps](img/c06_19.png)

图 6.19 列表 6.30 的输出，显示月度和停车罚单的平均数量

如图中所示，使用中心化我们只丢失第一行而不是前两行。这是否合适再次取决于您试图解决的问题。您还可以做很多比滚动平均值更多的事情。实际上，每个内置的聚合函数都可以作为滚动函数使用，例如`sum`和`count`。您还可以通过使用`apply`或`map_overlap`以与正常 DataFrame 或 Series 相同的方式实现自己的自定义滚动函数。

现在您已经有一些工具可以用来在 Dask 中数值描述和分析数据，这是一个很好的机会将我们的注意力转向数据分析的另一个同样重要的方面：可视化。如果您查看列表 6.30 代码的不缩写结果，您会看到趋势在数值上并不明确。在某些高点和一些低点之间，2017 年 6 月的罚单数量最终并没有远低于 2014 年 6 月的罚单数量。在这些时候，通过视觉识别趋势和模式比仅仅盯着数字要容易得多。通过可视化理解描述性统计和相关性也可能更加直观。因此，在下一章中，我们将继续寻找每月发放的罚单趋势，但我们将利用可视化的力量来尝试使我们的工作更加容易！

## 摘要

+   Dask DataFrame 拥有许多有用的统计方法，例如`mean`、`min`、`max`等。更多统计方法可以在 dask.array.stats 包中找到。

+   通过使用`describe`方法，可以为 DataFrame 或 Series 生成基本描述性统计。

+   聚合函数使用分割-应用-组合算法并行处理数据。在 DataFrame 的排序列上聚合将产生最佳性能。

+   相关性分析比较两个连续变量，而 t 检验比较一个连续变量与一个分类变量之间的关系。

+   您可以使用`Aggregate`对象来定义自己的聚合函数。

+   您可以使用滚动函数来分析时间索引上的趋势，例如移动平均。为了获得最佳性能，您应该按时间周期对数据进行分区。**  **# 7

使用 Seaborn 可视化 DataFrame

**本章涵盖**

+   使用准备-收集-绘图-减少模式来克服可视化大型数据集的挑战

+   使用 `seaborn.scatterplot` 和 `seaborn.regplot` 可视化连续关系

+   使用 Seaborn 可视化连续数据组 `seaborn.violinplot`

+   使用 `seaborn.heatmap` 可视化分类数据中的模式

在上一章中，我们通过查看描述性统计和一些其他数值属性对纽约市停车罚单数据进行了基本分析。虽然用数字描述数据是精确的，但结果可能有些难以解释，并且通常不是直观的。另一方面，我们人类在检测和理解视觉信息中的模式方面非常擅长。将可视化纳入我们的分析中可以帮助我们更好地理解数据集的整体构成以及不同变量之间是如何相互作用的。

例如，考虑我们在上一章中探讨的平均温度和发出的罚单数量之间的关系。我们计算了大约 0.14 的皮尔逊相关系数。我们得出结论，这两个变量之间存在弱正相关，这意味着我们应该预计随着平均温度的上升，发出的罚单数量会略有增加。鉴于我们的发现，我们应该预计全球气候变化将成为纽约市的盈利现象吗？或者关系的性质取决于我们正在查看的值范围？简单的相关系数无法传达所有这些信息。我们稍后会回到这个问题。现在，为了真正强调可视化在数据分析中的重要性，让我们看看统计学中的一个经典问题，即*安斯康姆四重奏*。安斯康姆四重奏是 1973 年由一位名叫弗朗西斯·安斯康姆的英国统计学家提出的假设数据集，他对他的领域对可视化的缺乏欣赏感到沮丧。他想证明仅用数值方法并不总是能讲全故事：组成他的四重奏的四个数据集具有相同的均值、方差、相关系数、回归线和确定系数。图 7.1 显示了组成安斯康姆四重奏的四个数据集。

![c07_01.png](img/c07_01.png)

图 7.1 安斯康姆四重奏强调了使用可视化进行有效数据分析的重要性。

如果我们仅依赖数值方法，我们可能会得出结论，这四个数据集完全相同。然而，从图形上看，它们讲述了一个不同的故事。其中两个数据集，X[3]和 X[4]，有极端的异常值。数据集 X[4]似乎有一个未定义的斜率，而数据集 X[2]似乎是一个非线性，可能是抛物线函数。因此，在通过可视化了解更多关于数据的信息后，我们可能使用的适当方法来数值描述和分析这四个数据集将完全不同。

注意到安斯康姆四重奏是一个非常小的数据集，因此将其作为一组散点图进行可视化既简单又直接。然而，由于数据量和种类的多样性，可视化大型数据集可能会很棘手。由于有各种各样的可视化可供选择，针对不同类型的数据，我们不可能在这本书中涵盖所有类型的可视化。因此，我们将介绍一些通用的模式和策略，您可以将它们扩展以生成许多种类的可视化，并且我们将介绍一些对分析结构化数据有用的常见可视化。一如既往地，图 7.2 展示了我们迄今为止所取得的成果以及我们接下来将关注的重点。

![c07_02.eps](img/c07_02.png)

图 7.2 *使用 Python 和 Dask 进行数据科学*的工作流程

在本章中，我们将继续进行探索性分析和假设的制定与测试，但重点是使用可视化深入分析。我们还将结合您在前面章节中学到的数据处理技术，例如聚合，以及新的技术如抽样。所有用于准备数据以进行可视化的计算都将使用 Dask 的 DataFrame API 执行。

## 7.1 准备-减少-收集-绘图模式

在可视化大型数据集时，我们面临一些挑战。从技术角度来看，绘制大量数据是意料之中的计算密集型操作，可能需要大量的内存。到目前为止，我们已经能够通过使用 Dask 在多个工作者之间分配工作来应对计算和内存密集型操作。但是，我们最终需要将所有我们想要在屏幕上绘制的想要的数据收集回单个线程以在屏幕上渲染。这意味着，如果我们想要绘制的数据集的大小超过了客户端机器上的内存，我们就无法绘制它。在下一章中，我们将探讨一个名为 Datashader 的库，它以新颖的方式克服了这些挑战。然而，Datashader 不支持我们将在本章讨论的一些可视化，因此我们需要解决技术问题。

在绘制大型数据集时，我们还需要注意的另一件事是，可视化的价值来自于快速直观地从数据中获取洞察力的能力。然而，面对大量数据时，可能会很容易感到不知所措。看看图 7.3 中的散点图。

![c07_03.png](img/c07_03.png)

图 7.3 非常密集的散点图示例

在散点图中几乎无法判断发生了什么，因为图上已经绘制了如此多的单独点。它看起来就像随机噪声！应用一些颜色编码可以使看到数据中的几个不同区域成为可能，但仍然很难看到这些区域开始和结束的位置，以及它们相互重叠的地方。这是可视化大型数据集的一个典型问题：在如此多的数据中，单个数据点不再对单独分析有用。相反，我们需要从数据中提炼出广泛的模式和行为。我们可以通过多种方式做到这一点，包括聚类、聚合或抽样。这三种技术中的任何一种都可以用来使数据更容易理解。

![c07_04.eps](img/c07_04.png)

图 7.4 应用聚类等降维技术可以使数据更容易解释。

图 7.4 显示了不同的数据集，该数据集仍然有相当多的点，但它也应用了聚类技术。这导致数据被清晰地分为三个不同的区域。尽管图上仍然有大量点，但由于可以概念上将我们的分析细分为解释三个不同组的行为，因此解释数据可能更容易。

为了克服绘制大型数据集的技术和概念挑战，我们将在本章的剩余部分使用准备-降维-收集-绘图模式来从 Dask DataFrame 生成可视化。最终，该模式的目的是将原始的大型数据集转换为更小的子集，该子集针对我们想要生成的可视化需求，并且尽可能多地使用 Dask 来完成工作。

![c07_05.eps](img/c07_05.png)

图 7.5 使用 Dask 可视化大型数据集的准备-降维-收集-绘图模式

图 7.5 展示了逐步的过程。我们首先从“准备”步骤开始，确定针对我们想要回答的问题，哪种可视化方式是合适的。我们是否对两个连续变量之间的关系感兴趣？选择散点图。如果我们想查看按类别划分的项目计数，条形图会是一个不错的选择。一旦我们确定了要生成的可视化类型，就要考虑需要在坐标轴上显示什么。这将决定我们需要从 DataFrame 中选择的列。此外，我们还需要考虑是否需要过滤数据。也许我们想要将分析集中在某个特定类别上。为此，我们需要编写一个过滤条件，这在第五章中已有介绍，以仅从该类别选择数据。

“减少”步骤完全是关于选择一个合适的方法。通常，你有两个选择：将数据聚合到对我们试图回答的问题有意义的组中，例如按月份对所有的观察值求和或平均，或者对数据进行随机抽样。选择聚合数据通常是试图回答的问题的自然结果。例如，在纽约市停车罚单数据集中，我们开始时有大约 1500 万个罚单。由于我们想知道每月发出了多少罚单，我们能够通过按月份分组将 1500 万个数据点减少到不到 50 个数据点，然后计算罚单的数量。如果我们想以每日或每小时的水平查看这些数据，我们仍然可以将原始的 1500 万个罚单减少到更少的数据点。如果无法以任何有意义的方式聚合数据，或者这不适合我们试图回答的问题，可以使用抽样来集中在预定的数据点上。然而，由于随机抽样依赖于随机机会，随机抽样的数据点可能无法真实反映数据中的潜在行为。这种情况在抽取样本非常小的时候尤其可能发生，因此在使用随机抽样时应该谨慎！

过程中的第三步“收集”是执行计算并将结果转换为一个单一的 Pandas DataFrame 的地方。从那里，我们可以使用减少后的数据与任何绘图包一起使用。最后一步“绘图”是调用可视化绘图方法并设置显示选项（如标题、颜色、大小等）的地方。这一步没有分布，因为我们已经在“收集”步骤中将所有数据集中到了一个地方。

现在，让我们看看使用此模式来可视化纽约市停车罚单数据集中的一些变量的几个示例。在这些示例中，我们将使用 Seaborn 来生成可视化。Seaborn 是 Python 开放数据科学栈的一部分，是一个基于 Matplotlib 的数据可视化库，Matplotlib 是另一个流行的可视化库。Seaborn 提供了一个很好的 Matplotlib 包装器，让你可以轻松地生成常见的统计数据可视化，如回归图、箱线图和散点图。如果你还没有安装 Seaborn，你可以在附录中找到安装说明。

## 7.2 使用散点图和 regplot 可视化连续关系

现在，我们将通过回到我们在上一章中查看的月平均温度和月度引用数量之间的相关性分析，来查看使用 prepare-reduce-collect-plot 模式的示例。给定 0.14 的皮尔逊相关系数，我们不会期望两者之间有太大的关系，但让我们看看皮尔逊相关系数是否真的讲述了整个故事。

### 7.2.1 使用 Dask 和 Seaborn 创建散点图

首先，我们将像往常一样开始导入相关模块，并加载我们在第五章末保存的数据。

列表 7.1 导入模块和数据

```
import dask.dataframe as dd
import pyarrow
from dask.diagnostics import ProgressBar
import os
import seaborn
import matplotlib.pyplot as plt

os.chdir('/Users/jesse/Documents')
nyc_data = dd.read_parquet('nyc_final', engine='pyarrow') 
```

我们将在这里继续导入 Seaborn 和 Matplotlib，因为我们很快将使用它们来设置最终图表的一些显示选项。如果这是你第一次使用 Seaborn，请注意：你经常会看到 Matplotlib 和 Seaborn 代码一起调用。由于 Seaborn 依赖于 Matplotlib 的绘图引擎（pyplot），控制渲染的可视化方面（如图大小和坐标轴限制）是通过 pyplot API 直接完成的。

要查看月平均温度和引用数量之间的关系，我们需要获取按月份/年份分组的平均月温度和引用次数的计数。由于引用次数可能比平均温度大几个数量级，温度将被放在 x 轴上，而引用次数将被放在 y 轴上。我们还将过滤掉 2017 年 6 月之后的数据，因为这些月份在此数据集中并未完全报告。现在我们已经确定了必要的数据，我们将生成准备和聚合数据的代码。

列表 7.2 准备数据

```
row_filter = ~nyc_data['Citation Issued Month Year'].isin(['07-2017','08-2017','09-2017','10-2017','11-2017','12-2017'])

nyc_data_filtered = nyc_data[row_filter]

citationsAndTemps = nyc_data_filtered.groupby('Citation Issued Month Year').agg({'Summons Number': 'count', 'Temp': 'mean'}) 
```

列表 7.2 应该看起来很熟悉，因为我们之前已经生成过这些数据来计算相关系数。和之前一样，我们只是过滤数据并对其应用 `agg` 方法（聚合）来计算按月份分组的引用次数和温度平均值。现在我们已准备好收集和绘制数据。

列表 7.3 收集和绘制数据

```
seaborn.set(style="whitegrid")
f, ax = plt.subplots(figsize=(10, 10))
seaborn.despine(f, left=True, bottom=True)

with ProgressBar():
    seaborn.scatterplot(x="Temp", y="Summons Number",
                data=citationsAndTemps.compute(), ax=ax)
    plt.ylim(ymin=0)
    plt.xlim(xmin=0) 
```

在 列表 7.3 中，我们首先设置了即将生成的散点图样式设置。`whitegrid` 样式生成一个看起来干净的图形，具有白色背景和灰色 x 和 y 网格线。接下来，我们使用 `plt.subplots` 函数创建一个空白图形并指定我们想要的尺寸。这样做是为了覆盖默认的 pyplot 图形大小，当在高分辨率屏幕上显示时可能会有些小。接下来调用 `seaborn.despine` 是对我们即将生成的图形的另一种美学修改。这仅仅移除了图形周围的边框框，所以我们只能看到绘图区域中的网格线。接下来，在 ProgressBar 上下文中（因为我们将从 Dask 移动数据到本地 Python 进程），我们调用 `seaborn.scatterplot` 函数来绘制图形。它所需参数相当简单：分别传递给 x 和 y 轴的变量名作为字符串，并传递一个 DataFrame 来绘制。在这个例子中，我们还传递了我们创建的自定义坐标轴对象，以确保散点图看起来是按照配置的方式。然而，此参数是可选的，如果你不传递坐标轴对象，它将使用默认值进行绘制。在最后两行中，我们将 y 和 x 轴的最小值分别设置为 0。这些方法在 `seaborn.scatterplot` 调用之后被调用，是因为 Matplotlib 将能够自动计算 x 和 y 的最大值。如果你在绘图之前调用这些方法，Matplotlib 还没有机会看到数据并计算最大值。因此，你需要传递一个显式的最大值，否则图形将无法正确显示。经过一些计算后，你应该会得到一个看起来像 图 7.6 的散点图。

![c07_06.png](img/c07_06.png)

图 7.6 平均温度与引用次数的散点图

图 7.6 确实显示了两个变量之间存在正相关关系。当我们从 30 度移动到 60 度时，引用次数通常会增加。点彼此之间相当分散，因此表明相关性较弱。

### 7.2.2 在散点图中添加线性回归线

我们可以通过绘制回归图而不是散点图来让 Seaborn 尝试帮助我们更好地看到数据的渐变模式。为此，我们将使用 `regplot` 函数。它所需参数与 `scatterplot` 函数相同，因此两者很容易互换。

列表 7.4 使用 `regplot` 在散点图中添加回归线

```
seaborn.set(style="whitegrid")
f, ax = plt.subplots(figsize=(10, 10))
seaborn.despine(f, left=True, bottom=True)

with ProgressBar():
    seaborn.regplot(x="Temp", y="Summons Number",
               data=citationsAndTemps.compute(), ax=ax,
               robust=True)
    plt.ylim(ymin=0)
    plt.xlim(xmin=0) 
```

在列表 7.4 中，你可以看到唯一改变的是将`regplot`的调用替换为`scatterplot`。我们还添加了可选参数`robust`。这个参数告诉 Seaborn 生成一个稳健的回归。稳健回归最小化了异常值对回归方程的影响。这意味着 y 轴上远离其他点的点不会很大程度地拉动我们试图通过这些点绘制的线（向上或向下）。这是好事，因为这些点不太可能经常出现，所以我们应将其视为异常而不是可能再次发生的观察结果。例如，看看图 7.6 中代表大约 140 万次引用的点。这发生在平均气温仅为约 30 华氏度的非常冷的月份。我们可以看到，其他同样寒冷的月份累积的引用量只有大约 70 万。在一个月内发放 140 万次引用，肯定发生了某些特殊情况，因为这看起来很不寻常。如果我们允许异常数据点影响我们的回归线，它会导致我们高估在寒冷月份可以发放的引用数量。这个数据集中似乎有几个异常值，所以使用稳健回归是个好主意。运行代码时，你会得到一个看起来像图 7.7 的回归图。

如你所见，一条线大致通过点的中心质量绘制。然而，请记住，回归是一种统计估计。线的绘制可能受到了异常观察（称为*异常值*）的影响。围绕线的阴影区域表示置信区间，这意味着有 95%的几率最佳拟合线位于该区域内部。线本身是根据这里提供的数据的最佳“猜测”。

![c07_07.png](img/c07_07.png)

图 7.7 平均温度与引用计数散点图，并添加了回归线

### 7.2.3 在散点图上添加非线性回归线

然而，它看起来并不特别适合。在更仔细地检查散点图后，似乎引用的数量实际上在 60 度左右开始逐渐减少。这从直观上是有道理的：也许在更极端的天气条件下，派出的执法官员巡逻次数更少。这将是一个很好的机会跟进管理层，看看我们的假设是否正确，或者是否存在其他解释来解释引用数量的下降。无论如何，这种关系似乎并不呈线性。相反，一个非线性方程，如抛物线，可能更适合数据。

![c07_08.eps](img/c07_08.png)

图 7.8 关系似乎是非线性的；关系在 60 度左右改变方向。

图 7.8 展示了为什么将抛物线拟合到数据可能会得到更准确的拟合。正如你所看到的，从 20 度到大约 60 度，关系似乎呈正相关：随着温度的升高，撰写的引用数量也增加。然而，在 60 度左右，关系似乎发生了方向上的反转。当温度从 60 度升高时，引用的数量似乎总体上有所减少。Seaborn 通过一些参数调整支持回归图中的非线性曲线拟合。

列表 7.5 将非线性曲线拟合到数据集

```
seaborn.set(style="whitegrid")
f, ax = plt.subplots(figsize=(10, 10))
seaborn.despine(f, left=True, bottom=True)

with ProgressBar():
    seaborn.regplot(x="Temp", y="Summons Number",
               data=citationsAndTemps.compute(), ax=ax,
               order=2)
    plt.ylim(ymin=0)
    plt.xlim(xmin=0) 
```

在列表 7.5 中，`robust`参数被替换为`order`参数。`order`参数决定了拟合非线性曲线时使用多少项。由于数据看起来大致呈抛物线形状，因此使用 2 阶（你可能还记得高中代数中抛物线有两个项：一个*x²*项和一个*x*项）。这产生了一个看起来像图 7.9 的回归图。

![c07_09.png](img/c07_09.png)

图 7.9 平均温度与引用计数拟合的非线性曲线散点图

图 7.9 看起来比之前的线性回归更适合数据。我们还学到了一些，如果我们只看皮尔逊相关系数，我们可能会错过的东西！接下来，我们将看看如何可视化分类数据中的关系。

## 7.3 使用提琴图可视化分类关系

纽约市停车罚单数据充满了许多分类变量，这为展示一个非常有用的可视化分析分类关系的工具提供了极好的机会：提琴图。一个提琴图的例子可以在图 7.10 中看到。

![c07_10.eps](img/c07_10.png)

图 7.10 展示了分类数据的相对分布的提琴图

提琴图与箱线图类似，因为它们都是变量几个统计属性的视觉表示，包括均值、中位数、25 百分位数、75 百分位数、最小值和最大值。但提琴图还把直方图纳入图中，因此你可以确定数据的分布情况以及最频繁出现的点在哪里。像箱线图一样，提琴图用于比较组间连续变量的行为。例如，我们可能想知道车辆年龄与车辆颜色之间的关系。黑色汽车倾向于较新还是较旧？你更有可能在新的红色汽车还是旧的绿色汽车中收到罚单？提琴图将帮助我们调查这些问题。

### 7.3.1 使用 Dask 和 Seaborn 创建提琴图

正如我们在前面的例子中所做的那样，我们将遵循准备-减少-收集-绘图的模式来生成 violinplot。我们需要的数据是每个违章记录上记录的车辆年龄和车辆颜色。然而，在这种情况下，没有逻辑方法可以将数据预聚合到更小的组中。为了生成描述性统计和直方图，我们需要原始观测值。因此，我们将转向抽样来帮助我们减少数据集。

为了举例说明，我们将我们的分析缩小到最常见的六种车辆颜色：黑色、白色、灰色、红色、蓝色和绿色。这将允许我们不需要先进行抽样就生成 violinplot，这样我们就可以比较使用整个数据集和使用数据随机样本的 violinplot 看起来像什么。

列表 7.6 读取和筛选数据

```
nyc_data_withVehicleAge = dd.read_parquet('nyc_data_vehicleAge', engine='pyarrow')

row_filter = nyc_data_withVehicleAge['Vehicle Color'].isin(['BLACK','WHITE','GREY','RED','GREEN','BLUE'])
column_filter = ['Vehicle Age','Vehicle Color']

ages_and_colors = nyc_data_withVehicleAge[row_filter][column_filter] 
```

对于这个例子，我们也在重用我们在第六章中生成的一些数据。这是那个我们计算每个违章记录的车辆年份和违章日期之间的差异的例子，以确定车辆在收到违章通知时的年龄。在列表 7.6 中，我们读取数据，选择相关列，并筛选出最常见车辆颜色。接下来，我们将快速计数以确定我们有多少个观测值。

列表 7.7 计数观测值

```
with ProgressBar():
    print(ages_and_colors.count().compute())

# Produces the output:
# Vehicle Age      4972085
# Vehicle Color    4972085
# dtype: int64 
```

有 4,972,085 个观测值，我们应该能够通过随机抽取 1%的观测值（不重复抽取）来获得一个相当有代表性的样本。首先，我们将看到所有 4.97 百万个点的 violinplot 是什么样的。

列表 7.8 创建 violinplot

```
seaborn.set(style="whitegrid")
f, ax = plt.subplots(figsize=(10, 10))
seaborn.despine(f, left=True, bottom=True)

group_order = ["RED", "GREEN", "BLUE", "BLACK", "WHITE", "GREY"]

with ProgressBar():
    seaborn.violinplot(x="Vehicle Color", y="Vehicle Age", data=ages_and_colors.compute(), order=group_order, palette=group_order, ax=ax) 
```

再次，我们首先设置图和坐标轴，就像之前一样。然后我们将颜色放入一个列表中，这样我们就可以告诉 Seaborn 如何在 violinplot 上排列组。然后，在`ProgressBar`上下文中，我们调用`seaborn.violinplot`函数来生成 violinplot。参数看起来应该很熟悉，因为它们与`scatterplot`和`regplot`相同。您还可以看到我们传递了定义的颜色列表。`order`参数允许您指定从左到右显示组的自定义顺序。否则，选择是随机的。如果您计划比较同一组中多个 violinplot 的实例，使用一致的排序顺序是很好的。我们还在`palette`参数中使用相同的列表，以确保 violinplot 的颜色与它们代表的车辆颜色相匹配（红色 violinplot 将是红色的，依此类推）。经过一些计算，您将得到一个看起来像图 7.11 的图表。

![c07_11.png](img/c07_11.png)

图 7.11 车辆颜色与车辆年龄的 violinplot

通过查看图 7.11 中的小提琴图，我们可以看到红色、蓝色、白色和灰色车辆的年龄中位数（用白色点表示）大致相同，而黑色车辆倾向于较新，绿色车辆倾向于较老。所有车辆颜色的最大年龄大致相同，但旧红色和绿色车辆比其他颜色的实例更多，这在红色和绿色图表的上部区域用较粗的线表示。较宽的区域表示观察到的数量更多，较窄的区域表示观察到的数量更少。白色图表的尖锐度看起来特别有趣，因为它看起来像奇数年龄的白色车辆比偶数年龄的车辆更不常见。这可能值得进一步研究以了解原因。

### 7.3.2 从 Dask DataFrame 中随机采样数据

现在我们将这个图表与数据的一个随机样本的图表进行比较。我们将保持绘图代码不变，但我们将从我们的过滤 DataFrame 中获取 1% 的随机样本。

列表 7.9 采样过滤 DataFrame

```
sample = ages_and_colors.sample(frac=0.01)

seaborn.set(style="whitegrid")
f, ax = plt.subplots(figsize=(10, 10))
seaborn.despine(f, left=True, bottom=True)

with ProgressBar():
    seaborn.violinplot(x="Vehicle Color", y="Vehicle Age", data=sample.compute(), order=group_order, palette=group_order, ax=ax) 
```

从 Dask DataFrame 中采样相当简单；在任意 DataFrame 上使用 `sample` 方法，并指定你想要采样的数据百分比，你将得到一个大小大约为指定百分比的过滤 DataFrame。默认情况下，采样是不带替换的。这意味着一旦从 DataFrame 中选择出一个车辆记录，该车辆记录就不能在同一个样本中再次被选中。这确保了你的样本中的所有观察都是唯一的。如果你想带替换地采样，你可以使用布尔 `replace` 参数来指定。请注意，你只能以百分比的形式指定样本大小——无法指定返回样本中的确切项目数。因此，你需要计算总体大小，并计算给出你想要样本大小的总体百分比。在这个例子中，49,000 已经足够大，所以我们已经进行了不带替换的 1% 样本。这将导致一个看起来像图 7.12 的图表。

![c07_12.png](img/c07_12.png)

图 7.12 随机样本的小提琴图

与图 7.11 相比，图 7.12 看起来非常相似。我们看到一般模式持续存在：黑色车辆倾向于较新，绿色车辆倾向于较老，并且比其他颜色的车辆，道路上红绿色较老的车辆更多。分布的形状大致相同，但它们失去了一些细节。白色和红色分布的形状比总体中的形状要少锯齿状。然而，总的来说，采样使我们能够从数据中得出类似的见解，而无需处理整个集合。

## 7.4 使用热图可视化两个分类关系

如您所见，小提琴图在您有一个分类变量时，有助于理解您数据的行为。然而，在我们所使用的纽约市停车罚单数据集中，拥有许多分类变量并不罕见。如果我们想看到分类变量如何相互作用，热图是一个非常实用的工具。虽然您可以使用热图来可视化任意两个分类变量之间的关系，但通常在时间维度的不同维度上使用热图更为常见。例如，我们在上一章中查看按月发布的引用趋势，并发现较暖和的月份比较冷的月份发布的引用更多，但也许还有另一个时间维度也有类似的模式。周可能是值得探索的：也许工作日比周末（或反之）发布的引用更多。

让我们看看周效应是否与年月效应相互作用。为此，我们需要获取每个引用所写的周和年月。然后，我们将按年月和周对引用进行聚合。这应该会自然地减少用于可视化的数据点数量到 84（12 个月乘以 7 天）。

列表 7.10 提取周和年月

```
from datetime import datetime
nyc_data_filtered = nyc_data[nyc_data['Issue Date'] < datetime(2017,1,1)]

day_of_week = nyc_data['Issue Date'].apply(lambda x: x.strftime("%A"), meta=str)    ①  

month_of_year = nyc_data['Issue Date'].apply(lambda x: x.strftime("%B"), meta=str) 
```

首先，我们将对“发布日期”列应用 `strftime` 函数，以分别提取周和年月，就像我们在第五章中之前对数据进行函数应用一样。

列表 7.11 将列重新添加到 DataFrame 中

```
nyc_data_with_dates_raw = nyc_data_filtered.assign(DayOfWeek = day_of_week).assign(MonthOfYear = month_of_year)
column_map = {'DayOfWeek': 'Day of Week', 'MonthOfYear': 'Month of Year'}
nyc_data_with_dates = nyc_data_with_dates_raw.rename(columns=column_map) 
```

接下来，我们使用之前学到的 drop-assign-rename 模式的 assign-rename 部分，将列重新添加到 DataFrame 中。

列表 7.12 按年月和周统计引用次数

```
with ProgressBar():
    summons_by_mydw = nyc_data_with_dates.groupby(['Day of Week', 'Month of Year'])['Summons Number'].count().compute() 
```

现在我们使用 `groupby` 方法按周和月来统计引用次数。

列表 7.13 将结果转换为交叉表

```
heatmap_data = summons_by_mydw.reset_index().pivot("Month of Year", "Day of Week", "Summons Number") 
```

在 Dask 完成计算聚合后，我们需要将数据转换成交叉表，以便在 DataFrame 中有 12 行（每个月一行）和 7 列（每周一天），我们将使用 `pivot` 方法。首先必须重置索引，因为年月和周将最初是结果 DataFrame 的索引，因此需要将它们移回单独的列，以便在 `pivot` 调用中引用它们。最后，我们可以生成热图。

列表 7.14 创建热图

```
months = ['January','February','March','April','May','June','July','August','September','October','November','December']
weekdays = ['Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday']

f, ax = plt.subplots(figsize=(10, 10))
seaborn.heatmap(heatmap_data.loc[months,weekdays], annot=True, fmt="d", linewidths=1, ax=ax) 
```

在调用`heatmap`函数之前，我们将月份和工作日按适当的顺序放入单独的列表中。正如我们在前面的例子中所看到的，任何基于命名时间维度的排序都会导致字母排序，因为 Pandas 不知道月份或工作日有任何特殊含义。在调用`heatmap`时，我们使用 DataFrame 上的`loc`方法来选择正确的行和列。或者，我们也可以使用之前演示的日期排序方法对 DataFrame 进行排序。`annot`参数告诉 Seaborn 在每个单元格中放置实际值，这样我们就可以确切地看到 7 月星期三发布的引用数量。`fmt`参数告诉 Seaborn 将内容格式化为数字而不是字符串，而`linewidths`参数调整了热图中每个单元格之间的间距。这个函数调用应该生成一个类似于图 7.13 的热图。热图非常容易阅读。浅色区域表示引用数量少，深色区域表示引用数量多。我们还用月份/工作日的实际引用数量注释了热图。

![c07_13.png](img/c07_13.png)

图 7.13 按周几和年月发布的引用热图

图 7.13 中的热图立即显示，周末发布的引用数量往往比工作日少，尤其是周日特别低。我们可能看到了周末值班执法官员较少的影响。12 月的周日似乎在任何月份/工作日组合中发布的引用数量最少，而 1 月的周四似乎发布的引用数量最多。这些可能是值得进一步探索的异常值。

希望你现在已经很好地理解了如何应用准备-减少-收集-绘图模式来为数据分析生成可视化。正如本章前面所述，这个模式也可以扩展到其他库。虽然 Seaborn 可以创建各种有用且吸引人的可视化，但任何可以接受 Pandas DataFrame 或 NumPy 数组作为输入的绘图库都可以在这个模式中轻松互换。

在下一章中，我们将探讨如何生成交互式可视化仪表板，这些仪表板对于数据探索和向最终用户报告都很有用。

## 摘要

+   故事可能“不止于”数值分析所能解释的内容——可视化数据总是值得的。

+   准备-减少-收集-绘图模式可以用来从大型数据集中创建可视化。你可以使用任何支持 Pandas 的数据可视化库来应用这种方法。

+   如果你的问题有意义，你可以通过聚合（例如，每月引用数）来减少数据。

+   在样本量足够大的情况下，随机抽样也可以是一种很好的方法来直观地近似数据的形状。

+   可以使用散点图来可视化两个连续变量之间的关系。

+   Regplots 可以用来绘制线性回归以及非线性回归。

+   可以使用小提琴图来可视化连续变量在分类变量上的分布。

+   可以使用热图来可视化两个分类变量。

# 8

使用 Datashader 可视化位置数据

**本章涵盖**

+   在下采样不适用的情况下，使用 Datashader 可视化大量数据点

+   使用 Datashader 和 Bokeh 绘制交互式热图

在上一章中，我们探讨了使用可视化从数据中获取洞察力的几种方法。然而，我们查看的每一种方法都依赖于找到解决方案来减少用于绘图的所用数据的大小。无论是通过随机抽样、过滤还是聚合数据，我们都使用了这些*下采样*技术来克服 Seaborn 和 Matplotlib 固有的限制。虽然我们已经表明这些技术是有用的，但下采样可能会使我们错过数据中的模式，因为我们正在丢弃数据。当处理高维数据，如位置数据时，这个问题最为明显。

想象一下，如果我们想使用纽约市停车罚单数据集来找出纽约市司机最有可能被罚款的地点。我们可以通过找到所有发出的罚单的经纬度平均值来实现这一点。然而，这只会告诉我们停车罚单的“平均”位置，而这个位置甚至可能不在城市街道上！整个城市可能有多个热点区域，但仅使用平均值我们无法得知这一点。我们可以尝试使用某种聚类算法，例如 k-Means，来识别多个热点区域，但这仍然有几个问题：中心点可能仍然不在任何城市街道上，而且我们必须手动选择要输入聚类算法的簇数量。如果我们对数据没有良好的理解，我们如何知道应该使用多少个簇？在这种情况下，唯一获得真正准确理解数据的方法是使用所有数据。但是，如果 Seaborn 和 Matplotlib 等绘图库无法很好地处理数百万甚至数十亿数据点的数据集，我们如何在不进行任何类型下采样的情况下可视化这些规模的数据集？这正是 Datashader 大放异彩的地方。在我们开始之前，简要看一下图 8.1，它展示了我们通过工作流程所取得的进展。

![c08_01.eps](img/c08_01.png)

图 8.1 使用 Python 和 Dask 进行数据科学的工作流程

在本章中，我们将通过查看另一种分析数据的方法来完善我们的工作流程中的探索性分析和假设形成与测试步骤。与上一章不同，我们在那里使用 prepare-reduce-collect-plot 模式在绘图之前对数据进行下采样，然后使用 Seaborn 绘制，我们将探讨如何直接使用 Datashader 绘制存储在 Dask DataFrames 中的数据。具体来说，我们将探讨如何使用 Datashader 在地图上绘制基于地理的数据。

## 8.1 什么是 Datashader 以及它是如何工作的？

Datashader 是 Python 开放数据科学栈中的一个相对较新的库，它被创建出来用于生成非常大数据集的有意义可视化。与我们在 Seaborn 中的工作不同，我们当时需要使用 Dask 在绘图之前将 Pandas DataFrame 下采样并具体化，而 Datashader 的绘图方法可以直接接受 Dask 对象，并充分利用分布式计算。Datashader 可以生成任何基于网格的可视化：散点图、折线图、热图等等。让我们一步步了解 Datashader 使用五步流程渲染图像的过程，以理解它是如何工作的。

在我们深入之前，让我们获取一些可以处理的数据。不幸的是，纽约市开放数据（NYC OpenData）没有发布纽约市停车罚单数据集中每个停车罚单发出的确切纬度/经度坐标。因此，我们将转向纽约市开放数据上可用的另一个中等规模的数据集，该数据集确实具有详细的位置数据：纽约市 311 服务调用数据库。311 服务调用是指市民向纽约市非紧急服务报告的问题，例如当街灯熄灭或道路上形成坑洼时。该数据集包含从 2010 年初至今所有报告问题的记录，并定期更新。作为本章的激励场景，我们将使用这些数据来回答以下问题：

使用纽约市 311 服务调用数据集，我们如何根据位置显示服务调用的频率，并在地图上绘制这些数据以找到常见问题区域？

下载数据的链接可以在以下位置找到：[`data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9`](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9)。要导出 CSV 格式的数据，请点击右上角的导出按钮并选择 CSV。此外，请确保在继续之前已安装 datashader、holoviews 和 geoviews 包。Holoviews 和 Geoviews 是 Datashader 的依赖项，必须安装才能使本章中的代码正确运行。这两个库都由 Datashader 用于创建交互式地图类型可视化。安装说明可以在附录中找到。在您下载数据后，导入必要的包并加载数据。

列表 8.1 加载数据和导入

```
import dask.dataframe as dd
from dask.diagnostics import ProgressBar
import os
import datashader
import datashader.transfer_functions
from datashader.utils import lnglat_to_meters
import holoviews
import geoviews
from holoviews.operation.datashader import datashade

os.chdir('/Users/jesse/Documents')    ①  

nyc311_geo_data = dd.read_csv('311_Service_Requests_from_2010_to_Present.csv', usecols=['Latitude','Longitude'])    ②   
```

列表 8.1 包含了所有启动的标准步骤：导入本章中我们将使用的包，设置工作目录，并读取数据。唯一值得注意的事情是我们现在只引入纬度和经度列。为此，我们将使用第四章中你学到的`usecols`参数。目前我们不需要其他任何列。

### 8.1.1 Datashader 渲染管道的五个阶段

数据和包准备就绪后，让我们继续了解 Datashader 的工作原理。Datashader 用于渲染图像的五个阶段是：

+   投影

+   聚合

+   变换

+   颜色映射

+   嵌入

第一步，*投影*，处理在 Datashader 上绘制图像的*Canvas*的建立。这包括选择图像的大小（例如，800 像素宽，600 像素高），将在 x 和 y 轴上绘制的变量，以及变量的范围，这用于在 Canvas 上定位可视化。Canvas 对象的解剖结构可以在图 8.2 中看到。

![c08_02.png](img/c08_02.png)

图 8.2 Canvas 对象的视觉表示

要创建 Canvas 对象，我们将调用 Canvas 构造函数并传入相关参数，如下所示。这个列表没有输出，因为我们创建的 Canvas 对象只是一个用于存放我们的可视化的容器。

列表 8.2 创建 Canvas 对象

```
x_range = (-74.3, -73.6)
y_range = (40.4, 41)
scene = datashader.Canvas(plot_width=600, plot_height=600, x_range=x_range, y_range=y_range) 
```

参数对于构造函数来说应该是全部自解释的：图像的宽度和高度决定了将要生成的图像大小（以像素为单位），而 x 和 y 范围参数设置了网格的界限。在这里，我们选择了大致对应纽约市周边区域的地图坐标。请记住，经度通常沿 x 轴绘制，而纬度通常沿 y 轴绘制。如果你在处理数据集时不确定使用哪个坐标范围，你可以使用第六章中学到的聚合函数计算每一列的最小值/最大值。

Datashader 绘图管道的第二步是*聚合*。但是等等——我们不是在几页之前就建立了 Datashader 应该使用所有数据而不进行下采样的原则吗？那么为什么 Datashader 会对数据进行聚合呢？Datashader 对*聚合*这个术语的使用方式与我们过去所讨论的略有不同。当我们谈论聚合时，我们指的是特定领域的聚合，例如按车辆年份分组停车罚单。在所有情况下，我们执行的聚合都是沿着数据中包含的特定维度进行的。另一方面，Datashader 将数据聚合到代表屏幕上像素的桶中。你的数据所使用的坐标系被映射到图像的像素区域，所有位于这些桶中的数据点都将应用聚合函数（如求和或平均值）。例如，如果每个像素恰好代表 1/100 度的纬度/经度，一个 100 x 100 的图像将覆盖 1 平方度的区域。在北纬 40 度，1 度的经度相当于 53 英里，1 度的纬度相当于 69 英里。这意味着如果我们生成一个覆盖纽约市周边区域的 100 x 100 图像，屏幕上的每个像素将代表大约 36.5 平方英里。这是一个相当低的分辨率，因为 36.5 平方英里区域内的所有 311 服务调用都将被聚合在一起。图 8.3 展示了 Datashader 如何执行聚合操作。

![c08_03.eps](img/c08_03.png)

图 8.3 聚合在原始点周围绘制区域，并对这些区域执行聚合操作；这些区域中的每一个都类似于最终可视化中的单个像素。

幸运的是，Datashader 会根据你在投影步骤中指定的宽/高和范围选项为你执行所有这些映射和聚合操作。小范围和大图像将导致空间的高分辨率图像，而大范围和小图像将导致空间的低分辨率图像。根据我们在列表 8.2 中指定的范围和大小，我们可以预期我们图像中的每个像素代表大约 120,000 平方英尺，这大约是纽约市标准街区面积的一半。因此，我们现在需要做的就是告诉 Datashader 我们希望它使用哪些数据。

列表 8.3 定义聚合

```
aggregation  = scene.points(nyc311_geo_data, 'Longitude', 'Latitude') 
```

这个调用非常简单，因为我们不需要对数据进行任何进一步的转换。我们只是告诉 Datashader 从 `nyc311_geo_data` DataFrame 中获取数据，在 x 轴上绘制经度列，在 y 轴上绘制纬度列。由于我们没有指定其他聚合方法，如求和、平均值等，Datashader 将简单地计算落入每个像素中的点的数量。因此，在我们的例子中，Datashader 将计算纽约市每个 120,000 平方英尺区域内的 311 服务调用数量。

Datashader 管道的第三步是**转换**。在这个例子中，我们没有必要对我们的数据进行任何转换，因为我们只是进行了一个简单的计数，但重要的是要注意，我们刚才创建的`aggregation`对象是一个简单的 xarray 对象，它代表了 Canvas 对象中定义的像素空间。这意味着我们可以对它执行任何我们想要的数组转换，例如过滤掉位于某个百分位数的像素，将数组乘以另一个数组，或者执行任何类型的线性代数转换。在这个特定的例子中，数组是 600 x 600，包含与该特定区域发生的服务调用相关的值以及映射回原始纬度/经度坐标。

![c08_04.eps](img/c08_04.png)

图 8.4 位于 300, 300 像素处的像素内容

在图 8.4 中，你可以看到像素 300, 300 处的值。140 的值不是该区域服务调用数量的计数。相反，该值表示与地图上所有其他区域相比，该区域发生服务调用的相对排名。0 的值表示该区域没有服务调用，该值在服务调用发生更频繁的区域增加。这个数字在下一步非常重要。

第四步是**颜色映射**。在这一步中，Datashader 将聚合步骤中计算的相对值映射到给定的颜色图。在这个例子中，我们使用默认的颜色图，从白色到深蓝色。底层数组中的值越高，蓝色的阴影就越深。这种颜色映射最终传达了我们想要知道的信息。图 8.5 演示了 Datashader 如何执行颜色映射步骤。

![c08_05.eps](img/c08_05.png)

图 8.5 颜色映射将排名值转换为颜色。

第五步也是最后一步是**嵌入**。这是 Datashader 使用聚合步骤中计算的信息以及颜色图来渲染最终图像的地方。为了触发最终渲染，我们在聚合对象上使用`shade`方法。如果我们想使用不同的颜色图（例如，从红色到蓝色），可以通过`cmap`参数指定。嵌入在图 8.6 中演示。

![c08_06.png](img/c08_06.png)

图 8.6 嵌入将最终图像渲染到屏幕上。

列表 8.4 渲染最终图像

```
image = datashader.transfer_functions.shade(aggregation) 
```

在列表 8.4 中调用`shade`方法将数据转换为图像，然后可以使用 IPython 显示。

### 8.1.2 创建 Datashader 可视化

回顾一下，以下是完整的代码。

列表 8.5 生成第一个 Datashader 可视化的完整代码

```
with ProgressBar():
    x_range = (-74.3, -73.6)
    y_range = (40.4, 41)
 scene = datashader.Canvas(plot_width=600, plot_height=600, x_range=x_range, y_range=y_range)    ①  
 aggregation  = scene.points(nyc311_geo_data, 'Longitude', 'Latitude')    ②  
 image = datashader.transfer_functions.shade(aggregation)    ③   
```

注意，我们像往常一样用`ProgressBar`上下文包裹了代码。实际上，Datashader 正在使用 Dask 为我们生成聚合，因此我们可以查看聚合的进度！如果你检查我们留下的`image`对象，你应该会看到类似于图 8.7 的内容。

![c08_07.png](img/c08_07.png)

图 8.7 Datashader 图像的输出

这非常令人兴奋！我们只用了几秒钟就绘制了大约 1600 万个数据点。如果你熟悉纽约市的地理，你应该能立即认出城市的形状。如果你不熟悉，也没关系——因为我们有坐标系统中的位置数据，我们可以将这个可视化叠加到地图上，帮助我们确定位置，我们将在下一节中这样做。你也可能好奇我们如何聚焦于城市的特定部分。图像中最左上角的岛屿是曼哈顿岛，纽约市人口最稠密的地区之一。整个岛屿被深色阴影覆盖是有道理的：更多的人与对城市服务的更多请求相关。事实上，唯一没有被深色阴影覆盖的区域是岛屿中间的白色矩形，这是纽约市著名的中央公园。也许我们只想关注下曼哈顿，并找出该城市特定部分的问题区域。在下一节中，我们将介绍如何使我们的可视化变得交互式，允许我们在城市周围平移和缩放。我们还将添加一些地图瓦片，以便我们更好地了解我们正在看的地方。在我们继续之前，让我们回顾一下 Datashader 的五步绘图阶段。每个阶段的总结可以在表 8.1 中看到。

表 8.1 Datashader 的五步绘图阶段

| **阶段** | **说明** |
| --- | --- |

| 投影聚合

变换

颜色映射

在同一“区域”（坐标/位置）内对数据进行分组

对聚合值应用数学变换

将原始值转换为屏幕上要绘制的颜色阴影

在画布上渲染最终图像 |

## 8.2 以交互式热图形式绘制位置数据

在我们将可视化变为交互式之前，我们应该考虑渲染每张图像所需的时间。任何平移或缩放都会动态地改变你在上一节中手动设置的 x 范围和 y 范围值。这将需要重新渲染整个图像。渲染新图像所需的时间越长，交互式功能就越不实用，因此我们希望尽可能减少处理时间。建议使用 Parquet 格式存储 Datashader 使用的数据，并使用 Snappy 压缩——这两者我们已经在第五章中介绍过了！在我们继续之前，我们将数据从 CSV 转换为 Parquet 格式。

然而，我们还有一件事要考虑。我们还想在地图上叠加我们的原始热图，这样我们就可以知道我们正在查看城市的哪些部分。另一个名为 Geoviews 的库允许你这样做。Geoviews 使用坐标数据从第三方地图服务获取 *地图瓦片*。

### 8.2.1 准备地理数据以进行地图瓦片化

地图瓦片是投影在网格上的地图块。例如，一个瓦片可能代表曼哈顿的一个平方英里，并包含该平方英里内的所有道路和地形特征。就像我们在 Datashader 中的数据一样，瓦片的大小和面积基于画布的范围和大小。这些瓦片由使用 Web API 交付必要瓦片的地图服务提供。然而，大多数地图服务不会按经纬度坐标索引地图瓦片。相反，它们使用一个称为 Web Mercator 的不同坐标系。Web Mercator 只是一个另一种网格坐标系，但为了生成正确的图像，我们需要将我们的经纬度坐标转换为 Web Mercator 坐标。幸运的是，Geoviews 有一个实用方法可以为我们完成这个转换。我们将运行转换，然后将转换后的坐标保存到 Parquet。

列表 8.6 准备地图瓦片化的数据

```
with ProgressBar():
 web_mercator_x, web_mercator_y = lnglat_to_meters(nyc311_geo_data['Longitude'], nyc311_geo_data['Latitude'])    ①  
 projected_coordinates = dd.concat([web_mercator_x, web_mercator_y], axis=1).dropna()    ②  
 transformed = projected_coordinates.rename(columns={'Longitude':'x', 'Latitude': 'y'})    ③  
 dd.to_parquet(path='nyc311_webmercator_coords', df=transformed, compression="SNAPPY")    ④   
```

在 列表 8.6 中，我们使用 `lnglat_to_meters` 方法将经纬度坐标转换为 Web Mercator 坐标。这个特定的方法接受两个输入对象（X 和 Y）并输出转换后的 X 和 Y 作为两个单独的对象。它可以接受 Dask Series 对象，而无需首先收集并实体化为 Pandas Series，所以我们只需将原始 DataFrame 的经度列传递给 X 值，将原始 DataFrame 的纬度列传递给 Y 值。

我们希望将这些值保存在一个单独的 DataFrame 中，所以我们将使用在第五章中学到的 `concat` 方法。然而，这次，我们不会用它来合并两个 DataFrame，而是用它来沿着列轴（axis 1）进行连接。你会收到一个警告，告诉你 Dask 假设两个 Series 之间的索引是对齐的，但在这个情况下你可以忽略它，因为 `web_mercator_x` 和 `web_mercator_y` 是按照相同的顺序创建的，使得它们的索引自然对齐。我们还将使用在第四章中用过的 `dropna` 方法来删除任何没有有效坐标的行。最后，我们将为了方便起见将列重命名为 `x` 和 `y`，并将结果保存到 Parquet 文件中。

### 8.2.2 创建交互式热图

现在，我们将读取 Parquet 文件并创建交互式可视化。

列表 8.7 创建交互式可视化

```
nyc311_geo_data = dd.read_parquet('nyc311_webmercator_coords')    ①  

holoviews.extension('bokeh')    ②  

stamen_api_url = 'http://tile.stamen.com/terrain/{Z}/{X}/{Y}.jpg'    ③  

plot_options  = dict(width=900, height=700, show_grid=False)    ④  

tile_provider  = geoviews.WMTS(stamen_api_url).opts(style=dict(alpha=0.8), plot=plot_options)    ⑤  

points = holoviews.Points(nyc311_geo_data, ['x', 'y'])
service_calls = datashade(points, x_sampling=1, y_sampling=1, width=900, height=700)    ⑥  

tile_provider * service_calls    ⑦   
```

在列表 8.7 中，我们首先将我们刚刚保存的 Parquet 数据读回到我们的会话中。接下来，我们需要在 Holoviews 中激活 Bokeh 扩展。这两个包管理可视化的交互部分，但我们不需要做任何更改即可让一切正常工作。我们将使用的地图瓦片提供者是来自一家名为 Stamen 的公司，该公司维护着一个由 OpenStreetMap 项目创建的开源街道地图数据仓库。我们将 API 的 URL 存储在一个变量中，以便地图瓦片提供者对象稍后可以使用它。接下来，我们将定义一些可视化参数，指定图像区域的宽度和高度。然后，我们使用`geoviews.WMTS`构造函数创建瓦片提供者对象。该对象用于在图像需要更新时调用 API URL 并获取正确的地图瓦片。我们只需要传递 URL 变量。我们使用`opts`方法将此调用与显示选项链在一起。然后，我们使用`holoviews.Points`函数创建热图，该函数与您在上一节中使用的`scene.points`方法非常相似。此外，我们不是使用`datashader.transfer_functions.shade`来生成图像，而是使用 Holoviews 的`datashade`函数。这允许 Holoviews 在我们使用 Bokeh 小部件平移/缩放时持续更新图像。最后一行将所有内容结合起来。虽然乘法运算符看起来有点奇怪，但这正是两个层折叠在一起以生成最终图像的方式。这也会启动 Bokeh 小部件并渲染第一张图像。您应该看到类似于图 8.8 的内容。

![c08_08.png](img/c08_08.png)

图 8.8 交互式热图

如您所见，我们在纽约市的地图上叠加了热图，一切完美对齐！请注意，我们在地图的外边缘有纬度和经度，以及在上右角的控制按钮以启用平移和缩放。图 8.9 显示了曼哈顿最南端的放大图像。

![c08_09.png](img/c08_09.png)

图 8.9 放大曼哈顿南端

您可以看到，当我们放大时，图像会随着地图瓦片更新。在新缩放级别重新渲染图像应该不到一秒钟。您还可以看到，相对于我们缩放的区域，有些区域的服务调用比其他区域多。例如，许多服务调用发生在百老汇，但沿一些侧街，如国家 9/11 纪念地周围，发生的调用较少。您可以在整个城市中平移和缩放以探索问题区域。

## 摘要

+   Datashader 可用于生成大型数据集的精确图像，而无需降采样。

+   每个 DataShader 对象由一个画布、一个聚合和一个传输函数组成。

+   DataShader 可视化基于画布区域中的像素数量进行聚合，它们的分辨率是动态的，允许你“放大”到图表上的特定区域。

+   Holoviews、Geoviews 和 Bokeh 可以与 Datashader 一起使用，以地图瓦片的形式生成交互式可视化。

+   地图瓦片通过瓦片提供者叠加在网格上。如果你的数据有经纬度坐标，它们应首先转换为 Web Mercator 坐标。***
