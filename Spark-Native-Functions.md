
Spark native functions offer ease-of-use, flexibility and performance benefits far beyond what Spark user-defined functions (UDFs) can do. To learn more about Spark native functions, read [this](https://blog.simeonov.com/2018/11/14/apache-spark-native-functions/). 

Once you build some native functions, you have to make a decision whether you want to use them only from Scala or also make them available via SparkSQL. Using them from Scala simply requires creating a `Column`-oriented instantiation API as done in Spark's `functions`. Using them from SparkSQL requires registration. spark-alchemy makes this easy.

Once you have built one or more native functions, you create a registration object that extends `NativeFunctionRegistration` and implements `expressions`, e.g., the way [`HLLFunctionRegistration`](https://github.com/swoop-inc/spark-alchemy/blob/master/alchemy/src/main/scala/com/swoop/alchemy/spark/expressions/hll/HLLFunctionRegistration.scala) does. As the comment in `NativeFunctionRegistration` says, this is code pulled from [`FunctionRegistry`](https://github.com/apache/spark/blob/master/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/FunctionRegistry.scala) in OSS Spark. 

To use the functions from SparkSQL, you have to register them by calling the equivalent of `HLLFunctionRegistration.registerFunctions(spark)`.

That's all there is to it.
