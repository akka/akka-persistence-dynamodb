/*
 * Copyright (C) 2024-2026 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.dynamodb.internal

import java.util.{ Map => JMap }

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import akka.annotation.InternalApi
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.QueryRequest

/**
 * INTERNAL API
 *
 * Finds the first journal item for a query (e.g. the latest event, when scanning backwards) that hasn't expired.
 *
 * Filtering expired items can't be combined with a limit of 1: DynamoDB applies the limit before the filter, so if the
 * first item has expired (but hasn't been removed by DynamoDB yet), the query would find nothing, even if later items
 * haven't expired. Instead, the first item is checked for expiry here, and only if it has expired are later items
 * queried (with the filter).
 */
@InternalApi private[internal] object FirstUnexpiredItem {

  /**
   * @param request
   *   query without a filter or limit, which must project the expiry attribute (if checking expiry) and not use the
   *   `:now` expression attribute value
   * @param attributeValues
   *   the expression attribute values of the request
   * @param pageSize
   *   limit for the queries after the first item has expired
   */
  def apply(
      client: DynamoDbAsyncClient,
      request: QueryRequest,
      attributeValues: Map[String, AttributeValue],
      checkExpiry: Boolean,
      nowSeconds: Long,
      pageSize: Int)(implicit ec: ExecutionContext): Future[Option[JMap[String, AttributeValue]]] = {
    import JournalAttributes._

    def hasExpired(item: JMap[String, AttributeValue]): Boolean =
      checkExpiry && item.containsKey(Expiry) && item.get(Expiry).n.toLong <= nowSeconds

    def firstFilteredFrom(startKey: JMap[String, AttributeValue]): Future[Option[JMap[String, AttributeValue]]] = {
      val filteredRequest = request.toBuilder
        .exclusiveStartKey(startKey)
        .expressionAttributeValues((attributeValues + (":now" -> AttributeValue.fromN(nowSeconds.toString))).asJava)
        .filterExpression(s"attribute_not_exists($Expiry) OR $Expiry > :now")
        .limit(pageSize)
        .build()

      client.query(filteredRequest).asScala.flatMap { response =>
        response.items().asScala.headOption match {
          case None if !response.lastEvaluatedKey.isEmpty => firstFilteredFrom(response.lastEvaluatedKey)
          case first                                      => Future.successful(first)
        }
      }
    }

    client.query(request.toBuilder.limit(1).build()).asScala.flatMap { response =>
      response.items().asScala.headOption match {
        case Some(item) if hasExpired(item) =>
          if (response.lastEvaluatedKey.isEmpty) Future.successful(None)
          else firstFilteredFrom(response.lastEvaluatedKey)

        case first => Future.successful(first)
      }
    }
  }
}
