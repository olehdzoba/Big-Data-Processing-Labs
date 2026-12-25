package practice

import org.apache.log4j.{Level, Logger}
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SQLContext, SparkSession}
import utils.{Commit, Loader, Stats}

import java.nio.file.{Files, Paths}
import scala.reflect.io.Path

object Practice {

  _init("C://winutils//bin//winutils.exe")

  //Set logger level (Warn excludes info)
  Logger.getLogger("org").setLevel(Level.WARN)
  Logger.getLogger("akka").setLevel(Level.WARN)


  //  This is mostly boilerplate code, read the docs if you are interested!
  val spark: SparkSession = SparkSession
    .builder
    .appName("Spark-Practice")
    .master("local[*]")
    .getOrCreate()

  implicit val sc: SparkContext = spark.sparkContext
  implicit val sql: SQLContext = spark.sqlContext

  import spark.implicits._

  val commitDF: DataFrame = Loader.loadJSON(Path("data/data_raw.json"))
  commitDF.cache()

  val commitRDD = commitDF.as[Commit].rdd
  commitRDD.cache()

  def main(argv: Array[String]): Unit = {
//    s1()
//    s2()
//    s3()
//    s4()
//    s5()
    sx(commitRDD)
  }

  implicit val getRepo: String => String = (url: String) => {
    val RepoRegex = """.+repos/[^/]+/([^/]+)/.*""".r

    (url match {
      case RepoRegex(repo) => Some(repo)
      case _ => None
    }).get
  }

  def sx(commits: RDD[Commit]): Unit = {

    commits
      .map(comm => (comm.commit.committer.name, getRepo(comm.url)))
      .groupByKey()
      .map{ case (commiter, repos) => (commiter, repos.toSet, repos.size) }
  }

  def s1(): Unit = {
    val nums = sc.parallelize(Seq(1, 2, 3, 4, 5, 6))

    // TODO: map, filter, reduce
    _print(nums.map(x => x * x))
    _print(nums.filter(x => x % 2 == 0))
    println(nums.filter(x => x % 2 == 0).sum())
  }

  def s2(): Unit = {
    val lines = sc.parallelize(Seq(
      "Spark makes data processing easy",
      "Spark is fast and powerful"
    ))

    val res = lines.flatMap(line => line.split(" "))
      .map(word => word.toLowerCase)
      .map(word => (word, 1))
      .reduceByKey(_ + _)
      .sortBy(x => x._2, ascending = false)
      .take(3)

    _printA(res)
  }

  def s3(): Unit = {
    val scores = sc.parallelize(Seq(
      ("Alice", 80), ("Bob", 90), ("Alice", 70), ("Bob", 100), ("Cathy", 85)
    ))

    val res = scores.aggregateByKey((0, 0))(
      (x, y) => (x._1 + y, x._2 + 1),
      (x, y) => (x._1 + y._1, x._2 + y._2)
    ).mapValues(x => x._1.toDouble / x._2)

    res.foreach(tuple => {
      println(tuple._1 + " -> " + tuple._2)
    })
  }

  def s4(): Unit = {
    val students = sc.parallelize(Seq(
      (1, "Alice"), (2, "Bob"), (3, "Cathy")
    ))

    val grades = sc.parallelize(Seq(
      (1, "A"), (2, "B"), (4, "A")
    ))

    val res = students.join(grades)
    _print(res)

    val res2 = students.leftOuterJoin(grades)
    _print(res2)

  }

  def s5(): Unit = {
    val logs = sc.parallelize(Seq(
      "INFO 2025-10-29 userA /home",
      "ERROR 2025-10-29 userB /api/data",
      "INFO 2025-10-29 userA /settings",
      "ERROR 2025-10-29 userC /api",
      "INFO 2025-10-29 userB /home"
    ))

    val inter = logs.map(log => log.split(" "))
      .map(row => (row(2), row(0)))

    val res = inter.groupByKey()
      .mapValues(levels => {
        levels.groupBy(x => x).mapValues(x => x.size)
      })

    res.foreach(tuple => {
      val (user, logs) = tuple
      println(s"(${user}, (${logs.toString}))")
    })
  }

  private def _print[T](rdd: RDD[T]): Unit = {
    println(rdd.collect().mkString("Array(", ", ", ")"))
  }

  private def _printA[T](array: Array[T]): Unit = {
    println(array.mkString("Array(", ", ", ")"))
  }

  private def _init(filename: String): Unit = {
    val osName = System.getProperty("os.name").toLowerCase();
    if (osName.contains("windows")) {

      val winPath = Paths.get(getClass.getResource("/winutils.exe").toURI)

      val systemDrive = System.getenv("SystemDrive")
      val path = Paths.get(s"$systemDrive//winutils//bin")

      if (!(Files.exists(path) && Files.isDirectory(path))) {
        Files.createDirectories(path)
        Files.copy(winPath, Paths.get(filename))
      }

      System.setProperty("hadoop.home.dir", s"$systemDrive//winutils")
    }
  }
}
