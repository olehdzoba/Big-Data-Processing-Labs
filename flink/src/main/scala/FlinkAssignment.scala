import java.text.SimpleDateFormat
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.scala.{DataStream, StreamExecutionEnvironment}
import org.apache.flink.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{SlidingEventTimeWindows, TumblingEventTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import util.Protocol.{Commit, CommitGeo, CommitSummary}
import util.{CommitGeoParser, CommitParser}
import java.util.Date

/** Do NOT rename this class, otherwise autograding will fail. **/
object FlinkAssignment {
  val env: StreamExecutionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment

  def main(args: Array[String]): Unit = {

    /**
     * Setups the streaming environment including loading and parsing of the datasets.
     *
     * DO NOT TOUCH!
     */
    env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)
    env.setParallelism(1)

    // Read and parses commit stream.
    val commitStream =
      env
        .readTextFile("data/flink_commits_sampled_10.json")
        .map(new CommitParser)

    // Read and parses commit geo stream.
    val commitGeoStream =
      env
        .readTextFile("data/flink_commits_geo.json")
        .map(new CommitGeoParser)

    /** Use the space below to print and test your questions. */
//    question_one(commitStream).print()
//    question_two(commitStream).print()
//    question_three(commitStream).print()
//    question_four(commitStream).print()
//    question_five(commitStream).print()
//    question_six(commitStream).print()
//    question_seven(commitStream).print()
//    Q8 and Q9 were not implemented

    /** Start the streaming environment. **/
    env.execute()
  }

  /**
   * Write a Flink application which outputs the sha of commits with at least 20 additions.
   * Output format: sha
   */
  def question_one(input: DataStream[Commit]): DataStream[String] = {
    input
      .filter(comm => comm.stats match {
        case Some(s) => s.additions >= 20
        case _ => false
      })
      .map(_.sha)
  }

  /**
   * Write a Flink application which outputs the names of the files with more than 30 deletions.
   * Output format:  fileName
   */
  def question_two(input: DataStream[Commit]): DataStream[String] = {
    input
      .flatMap(comm => comm.files
        .filter(file => file.deletions > 30)
        .flatMap(file => file.filename)
      )
  }

  /**
   * Count the occurrences of Java and Scala files. I.e. files ending with either .scala or .java.
   * Output format: (fileExtension, #occurrences)
   */
  def question_three(input: DataStream[Commit]): DataStream[(String, Int)] = {
    input
      .flatMap(comm => comm.files
        .flatMap(file => file.filename)
        .filter(filename => filename.endsWith(".scala") || filename.endsWith(".java"))
        .flatMap(filename => filename.split("\\.").lastOption)
      )
      .map(ext => (ext, 1))
      .keyBy(_._1)
      .reduce((acc, el) => (acc._1, acc._2 + el._2))
  }

  /**
   * Count the total amount of changes for each file status (e.g. modified, removed or added) for the following extensions: .js and .py.
   * Output format: (extension, status, count)
   */
  def question_four(
                     input: DataStream[Commit]): DataStream[(String, String, Int)] = {
    input
      .flatMap(comm => comm.files
        .filter(file => file.filename.nonEmpty && file.status.nonEmpty)
        .map(file => (file.filename.get, file.status.get, file.changes))
        .filter(tuple => tuple._1.endsWith(".js") || tuple._1.endsWith(".py"))
        .map(tuple => (tuple._1.split("\\.").lastOption, tuple._2, tuple._3))
        .filter(tuple => tuple._1.nonEmpty) // a bit redundant because they must end with .js/.py due to filter before
        .map(tuple => (tuple._1.get, tuple._2, tuple._3))
      )
      .map(tuple => ((tuple._1, tuple._2), tuple._3))
      .keyBy(_._1)
      .reduce((acc, el) => (acc._1, acc._2 + el._2))
      .map { t => {
        val ((ext, status), changes) = t
        (ext, status, changes)
      } }
  }

  /**
   * For every day output the amount of commits. Include the timestamp in the following format dd-MM-yyyy; e.g. (26-06-2019, 4) meaning on the 26th of June 2019 there were 4 commits.
   * Make use of a non-keyed window.
   * Output format: (date, count)
   */
  def question_five(input: DataStream[Commit]): DataStream[(String, Int)] = {
    val formatter = new SimpleDateFormat("dd-MM-yyyy")

    input
      .assignAscendingTimestamps(_.commit.committer.date.getTime)
      .windowAll(TumblingEventTimeWindows.of(Time.days(1)))
      .fold(("", 0)) { (acc, el) => (formatter.format(el.commit.committer.date), acc._2 + 1) }
  }

  /**
   * Consider two types of commits; small commits and large commits whereas small: 0 <= x <= 20 and large: x > 20 where x = total amount of changes.
   * Compute every 12 hours the amount of small and large commits in the last 48 hours.
   * Output format: (type, count)
   */
  def question_six(input: DataStream[Commit]): DataStream[(String, Int)] = {
    input
      .assignAscendingTimestamps(_.commit.committer.date.getTime)
      .flatMap(_.stats)
      .map(stats => {
        val size = if (stats.total <= 20) "small" else "large"
        (size, 1)
      })
      .keyBy(_._1)
      .window(SlidingEventTimeWindows.of(Time.hours(48), Time.hours(12)))
      .reduce( (acc, _) => (acc._1, acc._2 + 1))
  }

  /**
   * For each repository compute a daily commit summary and output the summaries with more than 20 commits and at most 2 unique committers. The CommitSummary case class is already defined.
   *
   * The fields of this case class:
   *
   * repo: name of the repo.
   * date: use the start of the window in format "dd-MM-yyyy".
   * amountOfCommits: the number of commits on that day for that repository.
   * amountOfCommitters: the amount of unique committers contributing to the repository.
   * totalChanges: the sum of total changes in all commits.
   * topCommitter: the top committer of that day i.e. with the most commits. Note: if there are multiple top committers; create a comma separated string sorted alphabetically e.g. `georgios,jeroen,wouter`
   *
   * Hint: Write your own ProcessWindowFunction.
   * Output format: CommitSummary
   */
  def question_seven(
                      commitStream: DataStream[Commit]): DataStream[CommitSummary] = {
    // todo: possible error in url?
    val RepoRegex = """.+repos/([^/]+/[^/]+)/.*""".r

    val getRepo = (url: String) => url match {
      case RepoRegex(repo) => Some(repo)
      case _ => None
    }

    val getTopCommiters = (commits: Iterable[Commit]) => {
      // todo: remove if unnecessary condition
      if (commits.isEmpty) ""
      else {
        // todo: check with comm.commit.committer (move back to author)!
        val sorted = commits
          .map(comm => (comm.commit.committer.email, comm.commit.committer.name))
          .groupBy(_._1)
          .map { case (_, lst) => (lst.head._2, lst.size) }

        val max = sorted.values.max

        sorted
          .filter(x => x._2 == max)
          .keys
          .toList
          .sorted
          .mkString(",")
      }
    }

    val formatter = new SimpleDateFormat("dd-MM-yyyy")

    class DailyCommitSummaryProcessor extends ProcessWindowFunction[Commit, CommitSummary, String, TimeWindow] {

      def process(key: String, context: Context, input: Iterable[Commit], out: Collector[CommitSummary]): Unit = {
        val repo = key
        val date = formatter.format(new Date(context.window.getStart))
        val amountOfCommits = input.size

        val amountOfCommitters = input
          .map(comm => comm.commit.committer.email)
          .toSet
          .size

        val totalChanges = input.map(_.stats.map(_.total).getOrElse(0)).sum

        val mostPopularCommitter = getTopCommiters(input)

        out.collect(CommitSummary(repo, date, amountOfCommits, amountOfCommitters, totalChanges, mostPopularCommitter))
      }
    }

    commitStream
      .assignAscendingTimestamps(_.commit.committer.date.getTime)
      .filter(comm => getRepo(comm.url).nonEmpty)
      .keyBy(comm => getRepo(comm.url).get)
      .window(TumblingEventTimeWindows.of(Time.days(1)))
      .process(new DailyCommitSummaryProcessor())
      .filter(summary => summary.amountOfCommits > 20 && summary.amountOfCommitters <= 2)
  }

  /**
   * For this exercise there is another dataset containing CommitGeo events. A CommitGeo event stores the sha of a commit, a date and the continent it was produced in.
   * You can assume that for every commit there is a CommitGeo event arriving within a timeframe of 1 hour before and 30 minutes after the commit.
   * Get the weekly amount of changes for the java files (.java extension) per continent. If no java files are changed in a week, no output should be shown that week.
   *
   * Hint: Find the correct join to use!
   * Output format: (continent, amount)
   */
  def question_eight(
                      commitStream: DataStream[Commit],
                      geoStream: DataStream[CommitGeo]): DataStream[(String, Int)] = ???

  /**
   * Find all files that were added and removed within one day. Output as (repository, filename).
   *
   * Hint: Use the Complex Event Processing library (CEP).
   * Output format: (repository, filename)
   */
  def question_nine(
                     inputStream: DataStream[Commit]): DataStream[(String, String)] = ???

}
