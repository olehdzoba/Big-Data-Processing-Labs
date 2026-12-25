package dataset

import java.text.SimpleDateFormat
import java.util.SimpleTimeZone
import dataset.util.Commit.Commit
import org.json4s.native.Serialization
import org.json4s.{Formats, NoTypeHints}

import scala.io.Source
import scala.math.Ordering.Implicits._

/**
 * PART 5C - Mining Software Repositories
 *
 * Use your knowledge of functional programming to complete the following function.
 * You are recommended to use library functions when possible.
 *
 * The data is provided as a list of `Commit`s. This case class can be found in util/Commit.scala.
 * When asked for dates, use the `commit.commit.committer.date` field.
 *
 * This part is worth 7 points.
 */
object Part5C {
  implicit val formats: AnyRef with Formats = Serialization.formats(NoTypeHints)
  val source: List[Commit] = Source.fromResource("1000_commits.json").getLines().map(Serialization.read[Commit]).toList
//
//  def main(argv: Array[String]): Unit = {
////    source.map(x => x.commit.committer.date).drop(100).take(10).foreach(x => println(x))
//
//    println(mostProductivePart(source))
//    printFirstAndLastCommits(source)
//  }

  /** Q31 (7p)
   *
   * A day has different parts:
   *   Morning 5:00 to 11:59 5 = 11
   *   Afternoon 12:00 to 16:59 12 = 16
   *   Evening 17:00 to 20:59 17 = 20
   *   Night 21:00 to 4:59 21 = 4
   *
   * Which part of the day was the most productive in terms of commits ?
   * Return a tuple with the part of the day and the number of commits
   *
   * Be careful, as the dates are represented in the ZonedDateTime format,
   * which contains information about timezone. You must consider the
   * times in the UTC timezone.
   *
   * Hint: for the time, use `SimpleDateFormat` and `SimpleTimeZone`.
   */
  def mostProductivePart(input: List[Commit]): (String, Int) = {
    val counter = input.groupBy(x => {
      val date = x.commit.committer.date
      val sdf = new SimpleDateFormat("H")
      sdf.setTimeZone(new SimpleTimeZone(0, "UTC"))

      val hour = sdf.format(date).toInt

      hour match {
        case n if n >= 5 && n <= 11 => "morning"
        case n if n >= 12 && n <= 16 => "afternoon"
        case n if n >= 17 && n <= 20 => "evening"
        case _ => "night"
      }
    }).mapValues(_.size)

    counter.maxBy(_._2)
  }

//  def printFirstAndLastCommits(commits: List[Commit]): Unit = {
//    val sorted = commits.sortBy(_.commit.committer.date.getTime)
//
//    val first = sorted.head
//    val last  = sorted.last
//
//    println(s"First commit: ${first.commit.committer.date} by ${first.commit.committer.name}")
//    println(s"Last commit:  ${last.commit.committer.date} by ${last.commit.committer.name}")
//  }

  // END OF PART 5C & END OF THE LAB ^_^
  // Hope you enjoyed it and good luck with the next assignment!
}
